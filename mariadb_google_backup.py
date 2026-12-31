#!/root/venv/bin/python

from __future__ import annotations

import argparse
import datetime as dt
import fnmatch
import hashlib
import json
import html
import os
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
import urllib.error

from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload
from pathlib import Path
from typing import Any


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BACKUP_ROOT = Path("/backup/mariadb")
SETTINGS_FILE = Path("/root/backup-settings.json")
WORDPRESS_ROOT = BACKUP_ROOT / "wordpress"
FULL_ROOT = BACKUP_ROOT / "full"
BINLOG_ROOT = BACKUP_ROOT / "binlog"
LOG_FILE = Path("/backup/logs/backup.log")
LOCK_FILE = Path("/run/lock/mariadb-google-backup.lock")

MYSQL_CNF = Path("/root/.mariadb-backup.cnf")
MYSQL_SOCKET = "/run/mysqld/mysqld.sock"
MYSQL_BINLOG_DIR = Path("/var/lib/mysql/binlog")
MYSQL_PLUGIN_DIR = Path("/usr/lib/mysql/plugin")
MYSQL_PLUGIN_ARCHIVE_PATH = "system/usr/lib/mysql/plugin"

GOOGLE_CREDENTIALS = Path("/root/google-drive/credentials.json")
GOOGLE_TOKEN = Path("/root/google-drive/token.json")
GOOGLE_ROOT_NAME = "Sauvegardes-MariaDB"


RETENTION_DAYS = 7
SCHEMA_VERSION = 3
HOST = socket.gethostname()
TZ = dt.datetime.now().astimezone().tzname() or "local"

BINLOG_RE = re.compile(r"^(.+)\.(\d+)$")
HOURLY_SUCCESS_RE = re.compile(r"^SUCCESS-(\d{4}-\d{2}-\d{2})-(\d{2})$")
LOCK_FD = None
RUN_LOG_LINES: list[str] = []


# ---------------------------------------------------------------------------
# Generic
# ---------------------------------------------------------------------------

def now_iso() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def today() -> str:
    return dt.datetime.now().astimezone().date().isoformat()


def log(level: str, msg: str) -> None:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    line = f"{now_iso()} [{level}] {msg}"
    RUN_LOG_LINES.append(line)
    print(line, flush=True)
    with LOG_FILE.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def atomic_write(path: Path, text: str, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def write_json(path: Path, obj: Any) -> None:
    atomic_write(path, json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_settings() -> dict[str, Any]:
    """Charge le fichier de paramètres commun (emails et sauvegarde WordPress)."""
    if not SETTINGS_FILE.is_file():
        raise RuntimeError(f"Fichier de paramètres absent : {SETTINGS_FILE}")
    data = read_json(SETTINGS_FILE)
    if not isinstance(data, dict):
        raise RuntimeError(f"Format invalide dans {SETTINGS_FILE}: objet JSON attendu")
    return data


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    log("INFO", "Commande: " + " ".join(cmd))
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


# ---------------------------------------------------------------------------
# Lock, PID-aware
# ---------------------------------------------------------------------------

def ours(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError):
        return False
    try:
        cmd = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
        return ("mariadb_dual_backup.py" in cmd or "mariadb_google_backup.py" in cmd or "mariadb_kdrive_api_backup.py" in cmd or "backup_multicloud.py" in cmd)
    except Exception:
        return False


def acquire_lock() -> None:
    global LOCK_FD
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"pid": os.getpid(), "started_at": now_iso(), "host": HOST}) + "\n"

    try:
        fd = os.open(str(LOCK_FILE), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        LOCK_FD = os.fdopen(fd, "w", encoding="utf-8")
        LOCK_FD.write(payload)
        LOCK_FD.flush()
        os.fsync(fd)
        return
    except FileExistsError:
        pass

    try:
        old = json.loads(LOCK_FILE.read_text())
        pid = int(old.get("pid", -1))
    except Exception:
        pid = -1

    if pid > 0 and ours(pid):
        raise RuntimeError(f"Backup déjà en cours (PID {pid})")

    log("WARNING", "Lock obsolète supprimé")
    try:
        LOCK_FILE.unlink()
    except FileNotFoundError:
        pass

    fd = os.open(str(LOCK_FILE), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    LOCK_FD = os.fdopen(fd, "w", encoding="utf-8")
    LOCK_FD.write(payload)
    LOCK_FD.flush()
    os.fsync(fd)


def release_lock() -> None:
    global LOCK_FD
    try:
        if LOCK_FD:
            LOCK_FD.close()
    finally:
        LOCK_FD = None
        try:
            LOCK_FILE.unlink()
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------
# MariaDB
# ---------------------------------------------------------------------------

def mysql(sql: str) -> str:
    r = run([
        "mariadb",
        "--defaults-extra-file=" + str(MYSQL_CNF),
        "--socket=" + MYSQL_SOCKET,
        "--batch", "--skip-column-names", "-e", sql
    ])
    return r.stdout.strip()


def mysql_version() -> str:
    return mysql("SELECT VERSION();")


def flush_binlogs() -> None:
    mysql("FLUSH BINARY LOGS;")


def master_status() -> tuple[str, int]:
    out = mysql("SHOW MASTER STATUS;")
    fields = out.split("\t")
    if len(fields) < 2:
        raise RuntimeError(f"SHOW MASTER STATUS inattendu: {out!r}")
    return fields[0], int(fields[1])


# ---------------------------------------------------------------------------
# Checkpoints -- important v3 correction
# ---------------------------------------------------------------------------

def parse_kv(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text(errors="replace").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def validate_checkpoint(path: Path, expected_type: str) -> dict[str, str]:
    if not path.exists():
        raise RuntimeError(f"Checkpoint absent: {path}")
    kv = parse_kv(path)
    actual = kv.get("backup_type")
    if actual != expected_type:
        raise RuntimeError(
            f"Type de backup inattendu dans {path}: {actual!r}, "
            f"attendu {expected_type!r}"
        )

    for key in ("from_lsn", "to_lsn", "last_lsn"):
        if key not in kv:
            raise RuntimeError(f"{key} absent de {path}")
        try:
            int(kv[key])
        except ValueError:
            raise RuntimeError(f"{key} invalide dans {path}")

    if int(kv["last_lsn"]) < int(kv["to_lsn"]):
        raise RuntimeError(f"LSN incohérents dans {path}")

    return kv


def find_binlog_info(raw: Path) -> Path | None:
    for name in ("mariadb_backup_binlog_info", "xtrabackup_binlog_info"):
        p = raw / name
        if p.exists():
            return p
    return None


def parse_binlog_info(path: Path) -> dict[str, Any]:
    parts = path.read_text(errors="replace").strip().split()
    if len(parts) < 2:
        raise RuntimeError(f"Format binlog info invalide: {path}")
    return {"file": parts[0], "position": int(parts[1]), "raw": " ".join(parts)}


# ---------------------------------------------------------------------------
# kDrive via API officielle Infomaniak (sans WebDAV/rclone)
# ---------------------------------------------------------------------------

API_BASE = "https://api.infomaniak.com"
KDRIVE_TOKEN_FILE = Path("/root/kdrive/api-token")
KDRIVE_API_ENV = Path("/root/kdrive/kdrive-api.env")
KDRIVE_ROOT_NAME = "Sauvegardes-MariaDB"
KDRIVE_ID = ""
KDRIVE_TOKEN = ""


def load_kdrive_api_config() -> None:
    global KDRIVE_ID, KDRIVE_TOKEN
    values: dict[str, str] = {}
    if KDRIVE_API_ENV.exists():
        for raw in KDRIVE_API_ENV.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    KDRIVE_ID = values.get("KDRIVE_ID", "")
    if not KDRIVE_ID.isdigit():
        raise RuntimeError(f"KDRIVE_ID absent ou invalide dans {KDRIVE_API_ENV}")
    if not KDRIVE_TOKEN_FILE.exists():
        raise RuntimeError(f"Jeton API absent : {KDRIVE_TOKEN_FILE}")
    KDRIVE_TOKEN = KDRIVE_TOKEN_FILE.read_text(encoding="utf-8").strip()
    if not KDRIVE_TOKEN:
        raise RuntimeError(f"Jeton API vide : {KDRIVE_TOKEN_FILE}")


def api_request(method: str, path: str, *, query: dict[str, Any] | None = None,
                body: dict[str, Any] | None = None) -> Any:
    load_kdrive_api_config()
    from urllib.parse import urlencode
    url = f"{API_BASE}{path}"
    if query:
        url += "?" + urlencode(query, doseq=True)
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Authorization": f"Bearer {KDRIVE_TOKEN}", "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:1000]
        raise RuntimeError(f"API kDrive HTTP {exc.code} {method} {path}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"API kDrive inaccessible ({method} {path}): {exc}") from exc
    if not raw:
        return {}
    try:
        payload = json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Réponse JSON kDrive invalide pour {path}") from exc
    if isinstance(payload, dict) and payload.get("result") == "error":
        raise RuntimeError(f"API kDrive : {payload}")
    return payload


def drive():
    load_kdrive_api_config()
    payload = api_request("GET", f"/3/drive/{KDRIVE_ID}/files/1")
    if payload.get("result") != "success":
        raise RuntimeError(f"Test API kDrive inattendu : {payload}")
    return True


def list_children(parent_id: str | int, item_type: str | None = None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    cursor = None
    while True:
        query: dict[str, Any] = {}
        if item_type:
            query["type[]"] = item_type
        if cursor:
            query["cursor"] = cursor
        payload = api_request(
            "GET", f"/3/drive/{KDRIVE_ID}/files/{int(parent_id)}/files", query=query or None
        )
        data = payload.get("data", [])
        if isinstance(data, dict):
            # Tolérance aux enveloppes API variant selon la réponse.
            data = data.get("data", data.get("files", []))
        if isinstance(data, list):
            out.extend(x for x in data if isinstance(x, dict))
        if not payload.get("has_more"):
            break
        cursor = payload.get("cursor")
        if not cursor:
            raise RuntimeError("Pagination kDrive : has_more=true sans cursor")
    return out


def find_child(parent_id: str | int, name: str, item_type: str | None = None) -> dict[str, Any] | None:
    matches = [x for x in list_children(parent_id, item_type) if x.get("name") == name]
    if len(matches) > 1:
        raise RuntimeError(f"Plusieurs éléments kDrive nommés {name!r} dans le dossier {parent_id}")
    return matches[0] if matches else None


def ensure_folder(service, name: str, parent: str | int | None = None) -> str:
    parent_id = int(parent) if parent is not None else 1
    found = find_child(parent_id, name, "dir")
    if found:
        return str(found["id"])
    payload = api_request("POST", f"/3/drive/{KDRIVE_ID}/files/{parent_id}/directory", body={"name": name})
    data = payload.get("data", {})
    if payload.get("result") != "success" or not isinstance(data, dict) or not data.get("id"):
        raise RuntimeError(f"Création du dossier kDrive {name!r} non confirmée : {payload}")
    return str(data["id"])


def drive_tree(service, day: str | None = None) -> dict[str, str]:
    private = find_child(1, "Private", "dir")
    if not private:
        raise RuntimeError("Dossier kDrive 'Private' introuvable à la racine")
    KDRIVE_PRIVATE_ID = int(private["id"])
    root = ensure_folder(service, KDRIVE_ROOT_NAME, KDRIVE_PRIVATE_ID)
    full = ensure_folder(service, "full", root)
    binlog = ensure_folder(service, "binlog", root)
    wordpress = ensure_folder(service, "wordpress", root)
    out = {"root": root, "full": full, "binlog": binlog, "wordpress": wordpress}
    if day:
        out["full_day"] = ensure_folder(service, day, full)
        out["binlog_day"] = ensure_folder(service, day, binlog)
    return out


def api_curl_config() -> str:
    """Écrit une config curl temporaire root-only afin de ne pas exposer le jeton en argv."""
    load_kdrive_api_config()
    fd, name = tempfile.mkstemp(prefix="kdrive-curl-", text=True)
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write('header = "Authorization: Bearer ' + KDRIVE_TOKEN.replace('\\', '\\\\').replace('"', '\\"') + '"\n')
    return name


def download_drive_file(service, remote_id: str | int, dest: Path) -> None:
    load_kdrive_api_config()
    config = api_curl_config()
    try:
        url = f"{API_BASE}/2/drive/{KDRIVE_ID}/files/{int(remote_id)}/download"
        result = subprocess.run(["curl", "--silent", "--show-error", "--fail", "--location", "--config", config, "--output", str(dest), url], text=True, capture_output=True)
        if result.returncode != 0:
            raise RuntimeError(f"Téléchargement kDrive impossible (ID {remote_id}): {result.stderr.strip()}")
    finally:
        try: os.unlink(config)
        except FileNotFoundError: pass


def upload_idempotent(service, local: Path, parent: str | int, remote_name: str | None = None) -> dict[str, Any]:
    name = remote_name or local.name
    matches = [x for x in list_children(parent) if x.get("name") == name]
    if len(matches) > 1:
        raise RuntimeError(f"Doublons kDrive détectés pour {name!r}; nettoyage requis")
    local_size = local.stat().st_size
    local_sha = sha256(local)
    if matches:
        remote = matches[0]
        if int(remote.get("size", -1)) != local_size:
            raise RuntimeError(f"Conflit kDrive {name}: tailles différentes")
        with tempfile.TemporaryDirectory(prefix="kdrive-verify-") as td:
            tmp = Path(td) / "remote"
            download_drive_file(service, int(remote["id"]), tmp)
            remote_sha = sha256(tmp)
        if remote_sha != local_sha:
            raise RuntimeError(f"Conflit kDrive {name}: SHA-256 différent")
        return {"id": str(remote["id"]), "name": name, "size": local_size, "sha256": local_sha, "reused": True}
    if local_size > 1024 * 1024 * 1024:
        raise RuntimeError(f"Fichier {name} ({local_size} octets) supérieur à 1 Gio : l'upload par session n'est pas encore activé dans cette version. Le fichier local est conservé.")
    load_kdrive_api_config()
    from urllib.parse import urlencode
    url = f"{API_BASE}/3/drive/{KDRIVE_ID}/upload?" + urlencode({"total_size": local_size, "directory_id": int(parent), "file_name": name})
    config = api_curl_config()
    try:
        result = subprocess.run(["curl", "--silent", "--show-error", "--fail", "--location", "--config", config, "--request", "POST", "--header", "Content-Type: application/octet-stream", "--data-binary", "@" + str(local), url], text=True, capture_output=True)
        if result.returncode != 0:
            raise RuntimeError(f"Upload API kDrive échoué pour {name}: {result.stderr.strip()}")
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Réponse upload kDrive invalide pour {name}: {result.stdout[:500]!r}") from exc
        if payload.get("result") != "success" or not isinstance(payload.get("data"), dict) or not payload["data"].get("id"):
            raise RuntimeError(f"Upload kDrive non confirmé pour {name}: {payload}")
        remote = payload["data"]
        if int(remote.get("size", -1)) != local_size:
            raise RuntimeError(f"Taille distante inattendue après upload: {name}")
        return {"id": str(remote["id"]), "name": name, "size": local_size, "sha256": local_sha, "reused": False}
    finally:
        try: os.unlink(config)
        except FileNotFoundError: pass


def drive_delete(service, remote_id: str | int) -> None:
    payload = api_request("DELETE", f"/2/drive/{KDRIVE_ID}/files/{int(remote_id)}")
    if payload and payload.get("result") not in (None, "success"):
        raise RuntimeError(f"Suppression kDrive non confirmée pour {remote_id}: {payload}")


def remote_day_folder(service, kind: str, day: str) -> str | None:
    private = find_child(1, "Private", "dir")
    if not private:
        raise RuntimeError("Dossier kDrive 'Private' introuvable à la racine")
    KDRIVE_PRIVATE_ID = int(private["id"])
    root = find_child(KDRIVE_PRIVATE_ID, KDRIVE_ROOT_NAME, "dir")
    if not root: return None
    base = find_child(root["id"], kind, "dir")
    if not base: return None
    folder = find_child(base["id"], day, "dir")
    return str(folder["id"]) if folder else None


def delete_remote_folder_contents(service, folder_id: str | int) -> None:
    # Suppression récursive, distante d'abord. Les éléments vont à la corbeille kDrive.
    for child in list_children(folder_id):
        child_id = child.get("id")
        if child_id is None:
            raise RuntimeError(f"Élément kDrive sans ID dans le dossier {folder_id}")
        if child.get("type") == "dir":
            delete_remote_folder_contents(service, int(child_id))
        else:
            drive_delete(service, int(child_id))
    # La fonction reçoit le dossier de jour lui-même ; le supprimer aussi.
    drive_delete(service, int(folder_id))


# ---------------------------------------------------------------------------
# Google Drive (second destination)
# ---------------------------------------------------------------------------

def authorize_google() -> None:
    """Lance le flux OAuth interactif Google et enregistre un nouveau jeton."""
    if not GOOGLE_CREDENTIALS.is_file():
        raise FileNotFoundError(f"Fichier absent : {GOOGLE_CREDENTIALS}")

    # Import différé : requis uniquement pour la commande authorize-google.
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
    except ImportError as exc:
        raise RuntimeError(
            "Dépendance manquante : installe google-auth-oauthlib dans le "
            "même environnement Python que le script."
        ) from exc

    scopes = ["https://www.googleapis.com/auth/drive.file"]
    flow = InstalledAppFlow.from_client_secrets_file(str(GOOGLE_CREDENTIALS), scopes)

    print("Préparation de l'autorisation Google...", flush=True)
    print("Le serveur OAuth local écoute sur 127.0.0.1:8765.", flush=True)
    print(
        "Depuis un autre ordinateur, utilise un tunnel SSH local vers le port 8765 du serveur.",
        flush=True,
    )

    creds = flow.run_local_server(
        host="127.0.0.1",
        bind_addr="127.0.0.1",
        port=8765,
        open_browser=False,
        access_type="offline",
        prompt="consent",
        authorization_prompt_message="Ouvre cette URL dans ton navigateur : {url}",
        success_message="Autorisation Google réussie. Tu peux fermer cette fenêtre.",
    )

    if not creds.refresh_token:
        raise RuntimeError(
            "Google n'a pas fourni de refresh_token. Le token.json existant est conservé."
        )

    # Remplacement atomique : l'ancien token reste intact si l'OAuth échoue.
    atomic_write(GOOGLE_TOKEN, creds.to_json(), mode=0o600)
    print(f"Autorisation réussie. Nouveau jeton enregistré dans {GOOGLE_TOKEN}", flush=True)


def gdrive_service():
    if not GOOGLE_TOKEN.exists() or not GOOGLE_CREDENTIALS.exists():
        raise RuntimeError("credentials.json/token.json Google absents")
    creds = Credentials.from_authorized_user_file(
        str(GOOGLE_TOKEN),
        scopes=["https://www.googleapis.com/auth/drive.file"],
    )
    if creds.expired and creds.refresh_token:
        creds.refresh(Request())
        atomic_write(GOOGLE_TOKEN, creds.to_json())
    if not creds.valid:
        raise RuntimeError("Token Google invalide")
    return build("drive", "v3", credentials=creds, cache_discovery=False)

def gdrive_esc(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")

def gdrive_list_files(service, name: str, parent: str) -> list[dict[str, Any]]:
    q = (f"name = '{gdrive_esc(name)}' and "
         f"'{gdrive_esc(parent)}' in parents and trashed = false")
    return service.files().list(
        q=q, fields="files(id,name,size,md5Checksum,mimeType,parents)",
        pageSize=100, spaces="drive"
    ).execute().get("files", [])

def gdrive_find_folder(service, name: str, parent: str | None = None) -> dict[str, Any] | None:
    q = ("mimeType = 'application/vnd.google-apps.folder' and "
         f"name = '{gdrive_esc(name)}' and trashed = false")
    if parent:
        q += f" and '{gdrive_esc(parent)}' in parents"
    files = service.files().list(
        q=q, fields="files(id,name,parents)", pageSize=100, spaces="drive"
    ).execute().get("files", [])
    if len(files) > 1:
        raise RuntimeError(f"Plusieurs dossiers Google Drive {name!r}")
    return files[0] if files else None

def gdrive_ensure_folder(service, name: str, parent: str | None = None) -> str:
    found = gdrive_find_folder(service, name, parent)
    if found:
        return str(found["id"])
    body: dict[str, Any] = {"name": name, "mimeType": "application/vnd.google-apps.folder"}
    if parent:
        body["parents"] = [parent]
    return str(service.files().create(body=body, fields="id").execute()["id"])

def gdrive_tree(service, day: str | None = None) -> dict[str, str]:
    root = gdrive_ensure_folder(service, GOOGLE_ROOT_NAME)
    full = gdrive_ensure_folder(service, "full", root)
    binlog = gdrive_ensure_folder(service, "binlog", root)
    wordpress = gdrive_ensure_folder(service, "wordpress", root)
    out = {"root": root, "full": full, "binlog": binlog, "wordpress": wordpress}
    if day:
        out["full_day"] = gdrive_ensure_folder(service, day, full)
        out["binlog_day"] = gdrive_ensure_folder(service, day, binlog)
    return out

def gdrive_download(service, file_id: str, dest: Path) -> None:
    request = service.files().get_media(fileId=file_id)
    with dest.open("wb") as fh:
        dl = MediaIoBaseDownload(fh, request)
        done = False
        while not done:
            _, done = dl.next_chunk()

def gdrive_upload_idempotent(service, local: Path, parent: str, remote_name: str | None = None) -> dict[str, Any]:
    name = remote_name or local.name
    matches = gdrive_list_files(service, name, parent)
    if len(matches) > 1:
        raise RuntimeError(f"Doublons Google Drive détectés pour {name!r}")
    local_size = local.stat().st_size
    local_sha = sha256(local)
    if matches:
        remote = matches[0]
        if int(remote.get("size", -1)) != local_size:
            raise RuntimeError(f"Conflit Google Drive {name}: tailles différentes")
        with tempfile.TemporaryDirectory(prefix="gdrive-verify-") as td:
            tmp = Path(td) / "remote"
            gdrive_download(service, remote["id"], tmp)
            if sha256(tmp) != local_sha:
                raise RuntimeError(f"Conflit Google Drive {name}: SHA-256 différent")
        return {"id": str(remote["id"]), "name": name, "size": local_size, "sha256": local_sha, "reused": True}
    media = MediaFileUpload(str(local), resumable=True, chunksize=8 * 1024 * 1024)
    created = service.files().create(
        body={"name": name, "parents": [parent]}, media_body=media, fields="id,name,size"
    ).execute()
    if int(created.get("size", -1)) != local_size:
        raise RuntimeError(f"Taille distante Google Drive inattendue: {name}")
    return {"id": str(created["id"]), "name": name, "size": local_size, "sha256": local_sha, "reused": False}

def gdrive_delete(service, file_id: str | int) -> None:
    service.files().delete(fileId=str(file_id)).execute()

def gdrive_remote_day_folder(service, kind: str, day: str) -> str | None:
    root = gdrive_find_folder(service, GOOGLE_ROOT_NAME)
    if not root:
        return None
    parent = gdrive_find_folder(service, kind, str(root["id"]))
    if not parent:
        return None
    child = gdrive_find_folder(service, day, str(parent["id"]))
    return str(child["id"]) if child else None

def gdrive_delete_remote_folder_contents(service, folder_id: str | int) -> None:
    # Supprime récursivement le contenu puis le dossier lui-même.
    while True:
        files = service.files().list(
            q=f"'{gdrive_esc(str(folder_id))}' in parents and trashed = false",
            fields="files(id,name,mimeType)", pageSize=1000, spaces="drive"
        ).execute().get("files", [])
        if not files:
            break
        for item in files:
            if item.get("mimeType") == "application/vnd.google-apps.folder":
                gdrive_delete_remote_folder_contents(service, item["id"])
            else:
                gdrive_delete(service, item["id"])
    gdrive_delete(service, folder_id)

def upload_both(local: Path, k_parent: str | int | None, g_service, g_parent: str | int | None, remote_name: str | None = None) -> dict[str, dict[str, Any]]:
    """Tente les deux destinations indépendamment, même si l'initialisation de l'une échoue."""
    results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    name = remote_name or local.name
    try:
        if k_parent is None:
            raise RuntimeError("dossier distant kDrive indisponible (initialisation échouée)")
        result = upload_idempotent(None, local, k_parent, name)
        results["kdrive"] = result
        action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
        log("INFO", f"TRANSFERT kDrive OK | fichier={name} | {action} | id={result.get('id')} | taille={result.get('size')} octets")
    except Exception as exc:
        errors.append(f"kDrive: {exc}")
        log("ERROR", f"TRANSFERT kDrive ÉCHEC | fichier={name} | erreur={exc}")
    try:
        if g_service is None or g_parent is None:
            raise RuntimeError("destination Google Drive indisponible (initialisation/authentification échouée)")
        result = gdrive_upload_idempotent(g_service, local, str(g_parent), name)
        results["google"] = result
        action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
        log("INFO", f"TRANSFERT Google Drive OK | fichier={name} | {action} | id={result.get('id')} | taille={result.get('size')} octets")
    except Exception as exc:
        errors.append(f"Google Drive: {exc}")
        log("ERROR", f"TRANSFERT Google Drive ÉCHEC | fichier={name} | erreur={exc}")
    if errors:
        succeeded = ", ".join("kDrive" if key == "kdrive" else "Google Drive" for key in results) or "aucun"
        raise RuntimeError(f"Échec transfert {name}; destination(s) réussie(s): {succeeded}; erreurs: {' | '.join(errors)}")
    return results


# ---------------------------------------------------------------------------
# Full
# ---------------------------------------------------------------------------

def full_dir(day: str) -> Path:
    return FULL_ROOT / day


def run_full(day: str | None = None, force: bool = False) -> str:
    """
    FULL quotidien ou FULL manuel forcé.

    Mode normal :
      - un seul FULL par journée ;
      - si SUCCESS existe, SKIPPED.

    Mode --force :
      - permet un FULL supplémentaire à n'importe quelle heure ;
      - le FULL manuel est isolé dans un sous-dossier horodaté ;
      - il ne remplace jamais le FULL quotidien ;
      - il est couvert par la rétention de la journée.
    """
    now = dt.datetime.now().astimezone()
    day = day or now.date().isoformat()
    resume_existing = False

    if force:
        stamp = now.strftime("%Y%m%d-%H%M%S")
        manual_name = f"manual-{stamp}"
        root = full_dir(day) / manual_name

        # Évite une collision extrêmement improbable si deux exécutions
        # forcées se succèdent dans la même seconde.
        suffix = 2
        while root.exists():
            root = full_dir(day) / f"{manual_name}-{suffix}"
            suffix += 1

        manual_remote_name = root.name
    else:
        root = full_dir(day)
        manual_remote_name = None

        if (root / "SUCCESS").exists():
            log("INFO", f"FULL {day} déjà SUCCESS -> SKIPPED")
            return "SKIPPED"

        resume_existing = False
        archive_candidate = root / f"mariadb-full-{day}.tar.gz"
        meta_candidate = root / "backup.json"
        if root.exists() and archive_candidate.is_file() and meta_candidate.is_file():
            try:
                candidate_meta = read_json(meta_candidate)
                resume_existing = (
                    candidate_meta.get("archive") == archive_candidate.name
                    and int(candidate_meta.get("archive_size", -1)) == archive_candidate.stat().st_size
                    and candidate_meta.get("archive_sha256") == sha256(archive_candidate)
                )
            except Exception as exc:
                log("WARNING", f"Impossible de valider le FULL incomplet {day}: {exc}")
                resume_existing = False

        if root.exists() and not resume_existing:
            log("WARNING", f"FULL incomplet {day} sans archive réutilisable: suppression avant reprise")
            shutil.rmtree(root)
        elif resume_existing:
            log("WARNING", f"FULL {day} incomplet mais archive valide présente: reprise des transferts cloud sans refaire le backup")

    root.mkdir(parents=True, exist_ok=True)
    raw = root / "raw"
    if not resume_existing:
        raw.mkdir(parents=True)

    try:
        if resume_existing:
            archive = archive_candidate
            meta_path = meta_candidate
            meta = read_json(meta_path)
            log("INFO", f"Reprise du transfert de l'archive FULL existante: {archive}")
        else:
            # Les plugins installés peuvent être nécessaires à la restauration sur
            # un autre serveur. On refuse le FULL si le répertoire attendu est absent
            # ou vide, plutôt que de produire une sauvegarde incomplète silencieusement.
            if not MYSQL_PLUGIN_DIR.is_dir():
                raise RuntimeError(f"Répertoire des plugins MariaDB absent: {MYSQL_PLUGIN_DIR}")
            plugin_files = [p for p in MYSQL_PLUGIN_DIR.rglob("*") if p.is_file()]
            if not plugin_files:
                raise RuntimeError(f"Aucun fichier trouvé dans {MYSQL_PLUGIN_DIR}")

            version = mysql_version()
            log("INFO", f"MariaDB version: {version}")
            log("INFO", f"Plugins MariaDB inclus : {MYSQL_PLUGIN_DIR} ({len(plugin_files)} fichier(s))")

            r = run([
                "mariadb-backup",
                "--defaults-extra-file=" + str(MYSQL_CNF),
                "--socket=" + MYSQL_SOCKET,
                "--backup",
                "--target-dir=" + str(raw),
            ])
            if r.stdout.strip():
                log("INFO", r.stdout.strip())
            if r.stderr.strip():
                log("INFO", r.stderr.strip())

            # v3: before --prepare => full-backuped
            raw_checkpoint = validate_checkpoint(
                raw / "mariadb_backup_checkpoints", "full-backuped"
            )

            info_file = find_binlog_info(raw)
            binlog_info = parse_binlog_info(info_file) if info_file else None

            r = run([
                "mariadb-backup",
                "--defaults-extra-file=" + str(MYSQL_CNF),
                "--prepare",
                "--target-dir=" + str(raw),
            ])
            if r.stdout.strip():
                log("INFO", r.stdout.strip())
            if r.stderr.strip():
                log("INFO", r.stderr.strip())

            # v3: after --prepare => log-applied
            prepared_checkpoint = validate_checkpoint(
                raw / "mariadb_backup_checkpoints", "log-applied"
            )

            if force:
                archive_name = f"mariadb-full-{day}-{stamp}.tar.gz"
            else:
                archive_name = f"mariadb-full-{day}.tar.gz"

            archive = root / archive_name

            with tarfile.open(archive, "w:gz") as tar:
                tar.add(raw, arcname="raw")
                # Copie les plugins dans un chemin relatif explicite pour pouvoir
                # les restaurer vers /usr/lib/mysql/plugin sur le serveur cible.
                tar.add(MYSQL_PLUGIN_DIR, arcname=MYSQL_PLUGIN_ARCHIVE_PATH)

            with tarfile.open(archive, "r:gz") as tar:
                members = tar.getmembers()
                archived_plugin_files = [
                    m for m in members
                    if m.isfile() and m.name.startswith(MYSQL_PLUGIN_ARCHIVE_PATH + "/")
                ]
                if not archived_plugin_files:
                    raise RuntimeError("L'archive FULL ne contient aucun fichier de plugin MariaDB")
                for member in members:
                    if member.isfile():
                        with tar.extractfile(member) as f:
                            if f is not None:
                                while f.read(1024 * 1024):
                                    pass

            meta = {
                "schema_version": SCHEMA_VERSION,
                "mode": "full",
                "date": day,
                "server": HOST,
                "timezone": TZ,
                "created_at": now_iso(),
                "mariadb_version": version,
                "archive": archive.name,
                "archive_size": archive.stat().st_size,
                "archive_sha256": sha256(archive),
                "mysql_plugin_directory": str(MYSQL_PLUGIN_DIR),
                "mysql_plugin_archive_path": MYSQL_PLUGIN_ARCHIVE_PATH,
                "mysql_plugin_file_count": len(archived_plugin_files),
                "raw_checkpoint_before_prepare": raw_checkpoint,
                "prepared_checkpoint": prepared_checkpoint,
                "binlog_info": binlog_info,
            }

            if force:
                meta["manual"] = True
                meta["manual_directory"] = root.name

            meta_path = root / "backup.json"
        write_json(meta_path, meta)

        # Coordonnées de départ PITR à partir de cette sauvegarde FULL.
        # Le fichier indiqué dans binlog_info est celui qui contient la position
        # du checkpoint FULL : il faut commencer à cette position, pas au fichier
        # portant nécessairement le numéro suivant.
        pitr_info = meta.get("binlog_info")
        if isinstance(pitr_info, dict) and pitr_info.get("file") and pitr_info.get("position") is not None:
            log(
                "INFO",
                "PITR - fichier BINLOG de départ pour cette FULL : "
                f"{pitr_info['file']} | position de départ : {int(pitr_info['position'])} "
                "(coordonnées issues de backup.json)",
            )
            log(
                "INFO",
                "IMPORTANT PITR : la FULL ne contient pas les fichiers BINLOG. "
                f"Pour restaurer à une heure ultérieure, rejouer {pitr_info['file']} "
                f"à partir de la position {int(pitr_info['position'])}, puis les BINLOG "
                "suivants nécessaires jusqu'à l'heure cible.",
            )
        else:
            log(
                "WARNING",
                "PITR - coordonnées BINLOG absentes de cette FULL : "
                "impossible d'indiquer le fichier de départ dans l'email.",
            )

        # Initialiser chaque destination séparément : une erreur Google
        # (par ex. OAuth invalid_grant) ne doit pas empêcher l'upload kDrive.
        service = None
        tree: dict[str, str] = {}
        remote_parent = None
        try:
            service = drive()
            tree = drive_tree(service, day)
            remote_parent = tree["full_day"]
            if force:
                # Les FULL manuels sont isolés dans leur propre sous-dossier.
                remote_parent = ensure_folder(service, manual_remote_name, remote_parent)
        except Exception as exc:
            log("ERROR", f"Préparation destination kDrive échouée pour FULL {day}: {exc}")
            remote_parent = None

        gservice = None
        gtree: dict[str, str] = {}
        g_remote_parent = None
        try:
            gservice = gdrive_service()
            gtree = gdrive_tree(gservice, day)
            g_remote_parent = gtree["full_day"]
            if force:
                g_remote_parent = gdrive_ensure_folder(gservice, manual_remote_name, g_remote_parent)
        except Exception as exc:
            log("ERROR", f"Préparation destination Google Drive échouée pour FULL {day}: {exc}")
            g_remote_parent = None

        # Transferts FULL indépendants : un échec Google ne doit pas empêcher
        # l'envoi de backup.json vers kDrive (et inversement).
        # Les métadonnées restent stables entre deux tentatives ; les IDs distants
        # sont consignés dans les logs plutôt que dans backup.json, pour permettre
        # une reprise sans conflit de contenu avec un fichier déjà distant.
        archive_results: dict[str, dict[str, Any]] = {}
        transfer_errors: list[str] = []

        if remote_parent is None:
            transfer_errors.append("kDrive: dossier distant indisponible")
        else:
            try:
                result = upload_idempotent(None, archive, remote_parent, archive.name)
                archive_results["kdrive"] = result
                action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
                log(
                    "INFO",
                    f"TRANSFERT kDrive OK | fichier={archive.name} | {action} "
                    f"| id={result.get('id')} | taille={result.get('size')} octets",
                )
            except Exception as exc:
                transfer_errors.append(f"kDrive archive: {exc}")
                log("ERROR", f"TRANSFERT kDrive ÉCHEC | fichier={archive.name} | erreur={exc}")

        if gservice is None or g_remote_parent is None:
            transfer_errors.append("Google Drive: destination indisponible (initialisation/authentification échouée)")
            log(
                "ERROR",
                f"TRANSFERT Google Drive ÉCHEC | fichier={archive.name} "
                "| destination indisponible (initialisation/authentification échouée)",
            )
        else:
            try:
                result = gdrive_upload_idempotent(gservice, archive, str(g_remote_parent), archive.name)
                archive_results["google"] = result
                action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
                log(
                    "INFO",
                    f"TRANSFERT Google Drive OK | fichier={archive.name} | {action} "
                    f"| id={result.get('id')} | taille={result.get('size')} octets",
                )
            except Exception as exc:
                transfer_errors.append(f"Google Drive archive: {exc}")
                log("ERROR", f"TRANSFERT Google Drive ÉCHEC | fichier={archive.name} | erreur={exc}")

        # Envoyer backup.json sur chaque destination où l'archive est confirmée.
        # Cela garantit que kDrive reçoit ses métadonnées même si Google échoue.
        # On évite de déposer un backup.json orphelin si l'archive a échoué.
        if "kdrive" in archive_results:
            try:
                result = upload_idempotent(None, meta_path, remote_parent, "backup.json")
                action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
                log(
                    "INFO",
                    f"TRANSFERT kDrive OK | fichier=backup.json | {action} "
                    f"| id={result.get('id')} | taille={result.get('size')} octets",
                )
            except Exception as exc:
                transfer_errors.append(f"kDrive backup.json: {exc}")
                log("ERROR", f"TRANSFERT kDrive ÉCHEC | fichier=backup.json | erreur={exc}")

        if "google" in archive_results:
            try:
                result = gdrive_upload_idempotent(gservice, meta_path, str(g_remote_parent), "backup.json")
                action = "déjà présent et vérifié" if result.get("reused") else "upload effectué"
                log(
                    "INFO",
                    f"TRANSFERT Google Drive OK | fichier=backup.json | {action} "
                    f"| taille={result.get('size')} octets",
                )
            except Exception as exc:
                transfer_errors.append(f"Google Drive backup.json: {exc}")
                log("ERROR", f"TRANSFERT Google Drive ÉCHEC | fichier=backup.json | erreur={exc}")

        if transfer_errors:
            raise RuntimeError(
                "FULL incomplet : " + " | ".join(transfer_errors)
                + ". Les fichiers locaux sont conservés pour permettre une reprise."
            )

        (root / "SUCCESS").write_text(now_iso() + "\n", encoding="utf-8")

        # Raw data is deleted only after remote archive + metadata succeeded.
        if raw.exists():
            shutil.rmtree(raw)

        if force:
            log(
                "INFO",
                f"FULL MANUEL {day} {now.strftime('%H:%M:%S')} SUCCESS "
                f"-> {root.name}",
            )
        else:
            log("INFO", f"FULL {day} SUCCESS")

        return "SUCCESS"

    except Exception:
        if force:
            log("ERROR", f"Échec du FULL MANUEL {day}")
        else:
            log("ERROR", f"Échec du FULL {day}")
        raise


# ---------------------------------------------------------------------------
# WordPress + WooCommerce files
# ---------------------------------------------------------------------------

DEFAULT_WP_EXCLUDES = [
    ".git", ".svn", "node_modules", "vendor/bin", "wp-content/cache",
    "wp-content/upgrade", "wp-content/ai1wm-backups", "wp-content/updraft",
    "wp-content/wpvividbackups", "wp-content/backups", "wp-content/backup*",
    "*.log", "*.tmp", "*.temp", "*.swp", "*.bak",
]


def wordpress_config() -> dict[str, Any]:
    settings = load_settings()
    cfg = settings.get("wordpress", {})
    if not isinstance(cfg, dict):
        raise RuntimeError("La section 'wordpress' du fichier de paramètres doit être un objet")
    root_value = cfg.get("root")
    if not root_value:
        raise RuntimeError(f"Paramètre wordpress.root manquant dans {SETTINGS_FILE}")
    root = Path(root_value).expanduser().resolve()
    if not root.is_dir():
        raise RuntimeError(f"Répertoire WordPress introuvable : {root}")
    if not (root / "wp-admin").is_dir() or not (root / "wp-includes").is_dir():
        raise RuntimeError(f"Le répertoire indiqué ne ressemble pas à une installation WordPress : {root}")
    if not (root / "wp-config.php").is_file():
        raise RuntimeError(f"wp-config.php absent dans {root}; sauvegarde refusée pour éviter une archive incomplète")
    excludes = cfg.get("exclude", [])
    if not isinstance(excludes, list) or not all(isinstance(x, str) for x in excludes):
        raise RuntimeError("wordpress.exclude doit être une liste de chemins/patterns")
    return {
        "root": root,
        "exclude": DEFAULT_WP_EXCLUDES + excludes,
        "local_retention_days": int(cfg.get("local_retention_days", 7)),
    }


def _wp_tar_filter(exclude_patterns: list[str], backup_root: Path):
    """Filtre tar : exclut caches/temporaires, liens symboliques et archives récursives."""
    def _filter(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
        name = member.name.removeprefix("wordpress/").lstrip("/")
        if not name:
            return member
        parts = name.split("/")
        if member.issym() or member.islnk():
            return None
        if any(part in (".git", ".svn", "node_modules") for part in parts):
            return None
        if any(fnmatch.fnmatch(name, pattern) or fnmatch.fnmatch(parts[-1], pattern)
               for pattern in exclude_patterns):
            return None
        # Si BACKUP_ROOT se trouve sous la racine du site, ne jamais l'archiver.
        try:
            rel_backup = backup_root.resolve().relative_to(Path(_WP_ROOT_FOR_FILTER).resolve()).as_posix()
            if name == rel_backup or name.startswith(rel_backup.rstrip("/") + "/"):
                return None
        except (ValueError, NameError):
            pass
        return member
    return _filter


_WP_ROOT_FOR_FILTER: str | None = None


def _prune_local_wordpress(retention_days: int) -> None:
    if retention_days <= 0 or not WORDPRESS_ROOT.exists():
        return
    cutoff = dt.datetime.now().astimezone() - dt.timedelta(days=retention_days)
    for day_dir in WORDPRESS_ROOT.iterdir():
        if not day_dir.is_dir() or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day_dir.name):
            continue
        try:
            day_date = dt.datetime.strptime(day_dir.name, "%Y-%m-%d").replace(tzinfo=dt.datetime.now().astimezone().tzinfo)
        except ValueError:
            continue
        if day_date < cutoff:
            shutil.rmtree(day_dir)
            log("INFO", f"WORDPRESS RETENTION: suppression locale {day_dir}")


def run_wordpress(day: str | None = None, force: bool = False) -> str:
    """Archive les fichiers WordPress/WooCommerce puis les envoie sur les deux clouds."""
    cfg = wordpress_config()
    wp_root: Path = cfg["root"]
    day = day or today()
    stamp = dt.datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    local_dir = WORDPRESS_ROOT / day
    local_dir.mkdir(parents=True, exist_ok=True)
    archive = local_dir / f"wordpress-files-{stamp}.tar.gz"
    meta_path = local_dir / f"wordpress-files-{stamp}.json"

    global _WP_ROOT_FOR_FILTER
    _WP_ROOT_FOR_FILTER = str(wp_root)
    log("INFO", f"WORDPRESS: début sauvegarde des fichiers depuis {wp_root}")
    log("INFO", "WORDPRESS: la base de données et les binlogs restent gérés par le mécanisme MariaDB existant")

    try:
        with tarfile.open(archive, "w:gz", compresslevel=6) as tar:
            tar.add(
                wp_root,
                arcname="wordpress",
                recursive=True,
                filter=_wp_tar_filter(cfg["exclude"], BACKUP_ROOT),
            )
        os.chmod(archive, 0o600)
        if not archive.is_file() or archive.stat().st_size == 0:
            raise RuntimeError("Archive WordPress vide ou absente")

        # Teste la structure gzip/tar et lit intégralement les membres pour détecter
        # une archive tronquée avant tout transfert.
        with tarfile.open(archive, "r:gz") as tar:
            members = tar.getmembers()
            if not any(m.name == "wordpress/wp-config.php" for m in members):
                raise RuntimeError("wp-config.php absent de l'archive WordPress")
            for member in members:
                if member.isfile():
                    stream = tar.extractfile(member)
                    if stream is not None:
                        while stream.read(1024 * 1024):
                            pass

        meta = {
            "schema_version": 1,
            "mode": "wordpress-files",
            "date": day,
            "created_at": now_iso(),
            "server": HOST,
            "wordpress_root": str(wp_root),
            "archive": archive.name,
            "archive_size": archive.stat().st_size,
            "archive_sha256": sha256(archive),
            "excluded_patterns": cfg["exclude"],
            "database_backup": "managed separately by MariaDB full/binlog jobs",
        }
        write_json(meta_path, meta)

        # Initialisation des deux destinations indépendamment.
        k_parent = None
        try:
            kservice = drive()
            ktree = drive_tree(kservice, day)
            k_parent = ensure_folder(kservice, day, ktree["wordpress"])
        except Exception as exc:
            kservice = None
            log("ERROR", f"WORDPRESS: initialisation kDrive échouée: {exc}")

        g_parent = None
        try:
            gservice = gdrive_service()
            gtree = gdrive_tree(gservice, day)
            g_parent = gdrive_ensure_folder(gservice, day, gtree["wordpress"])
        except Exception as exc:
            gservice = None
            log("ERROR", f"WORDPRESS: initialisation Google Drive échouée: {exc}")

        errors: list[str] = []
        uploaded: list[str] = []
        if k_parent is not None:
            try:
                result = upload_idempotent(None, archive, k_parent, archive.name)
                uploaded.append("kDrive")
                log("INFO", f"TRANSFERT kDrive OK | WordPress {archive.name} | SHA256={result['sha256']}")
            except Exception as exc:
                errors.append(f"kDrive: {exc}")
                log("ERROR", f"TRANSFERT kDrive ÉCHEC | WordPress {archive.name} | {exc}")
        else:
            errors.append("kDrive: destination indisponible")

        if g_parent is not None and gservice is not None:
            try:
                result = gdrive_upload_idempotent(gservice, archive, str(g_parent), archive.name)
                uploaded.append("Google Drive")
                log("INFO", f"TRANSFERT Google Drive OK | WordPress {archive.name} | SHA256={result['sha256']}")
            except Exception as exc:
                errors.append(f"Google Drive: {exc}")
                log("ERROR", f"TRANSFERT Google Drive ÉCHEC | WordPress {archive.name} | {exc}")
        else:
            errors.append("Google Drive: destination indisponible")

        # Le manifeste n'est envoyé que sur les destinations ayant confirmé l'archive.
        if "kDrive" in uploaded:
            try:
                upload_idempotent(None, meta_path, k_parent, meta_path.name)
            except Exception as exc:
                errors.append(f"kDrive manifeste: {exc}")
        if "Google Drive" in uploaded:
            try:
                gdrive_upload_idempotent(gservice, meta_path, str(g_parent), meta_path.name)
            except Exception as exc:
                errors.append(f"Google Drive manifeste: {exc}")

        if errors:
            raise RuntimeError(
                f"Sauvegarde WordPress partielle; destinations ayant reçu l'archive: "
                f"{', '.join(uploaded) or 'aucune'}; erreurs: {' | '.join(errors)}. "
                "Les fichiers locaux sont conservés pour reprise."
            )

        (local_dir / f"SUCCESS-{stamp}").write_text(now_iso() + "\n", encoding="utf-8")
        log("INFO", f"WORDPRESS SUCCESS | archive={archive.name} | taille={archive.stat().st_size} octets")
        _prune_local_wordpress(cfg["local_retention_days"])
        return "SUCCESS"
    except Exception:
        log("ERROR", f"WORDPRESS FAILED | archive locale conservée: {archive}")
        raise
    finally:
        _WP_ROOT_FOR_FILTER = None


# ---------------------------------------------------------------------------
# Binlogs
# ---------------------------------------------------------------------------

def parse_binlog_name(name: str) -> tuple[str, int] | None:
    m = BINLOG_RE.match(name)
    return (m.group(1), int(m.group(2))) if m else None


def source_closed_binlogs() -> list[Path]:
    flush_binlogs()
    active, _ = master_status()
    out = []
    if not MYSQL_BINLOG_DIR.exists():
        return out
    for p in MYSQL_BINLOG_DIR.iterdir():
        if not p.is_file() or p.name == active:
            continue
        if parse_binlog_name(p.name):
            out.append(p)
    return sorted(out, key=lambda x: parse_binlog_name(x.name)[1])


def manifest_path(day: str) -> Path:
    return BINLOG_ROOT / day / "manifest.json"


def load_manifest(day: str) -> dict[str, Any]:
    p = manifest_path(day)
    if not p.exists():
        return {
            "schema_version": SCHEMA_VERSION,
            "mode": "binlog",
            "date": day,
            "server": HOST,
            "timezone": TZ,
            "created_at": now_iso(),
            "updated_at": now_iso(),
            "binlogs": {},
        }
    return read_json(p)


def validate_chain(
    entries: dict[str, Any],
    floor: tuple[str, int] | None = None,
) -> None:
    parsed = []
    prefixes = set()
    for name in entries:
        x = parse_binlog_name(name)
        if not x:
            raise RuntimeError(f"Nom de binlog invalide: {name}")
        if not name_is_needed(name, floor):
            continue
        prefixes.add(x[0])
        parsed.append((x[1], name))
    if len(prefixes) > 1:
        raise RuntimeError(f"Plusieurs préfixes binlog: {sorted(prefixes)}")
    parsed.sort()
    for a, b in zip(parsed, parsed[1:]):
        if b[0] != a[0] + 1:
            raise RuntimeError(f"Chaîne binlog discontinue: {a[1]} -> {b[1]}")


def retained_binlog_floor(reference_date: dt.date) -> tuple[str, int] | None:
    """Premier binlog requis par tous les FULL réussis des 7 jours retenus.

    Prend en compte le FULL quotidien (full/YYYY-MM-DD/) et les FULL manuels
    (full/YYYY-MM-DD/manual-*/). En cas de référence manquante ou invalide sur
    un FULL réussi, ne filtre aucun binlog : la sécurité prime.
    """
    refs: list[tuple[str, int]] = []

    for retained_day in retained_days(reference_date):
        day_root = FULL_ROOT / retained_day
        if not day_root.is_dir():
            continue

        # Seuls les FULL explicitement marqués SUCCESS sont retenus.
        successful_fulls: list[Path] = []
        if (day_root / "SUCCESS").is_file():
            successful_fulls.append(day_root)

        successful_fulls.extend(
            child
            for child in sorted(day_root.glob("manual-*"))
            if child.is_dir() and (child / "SUCCESS").is_file()
        )

        for full_dir in successful_fulls:
            metadata = full_dir / "backup.json"
            if not metadata.is_file():
                log(
                    "WARNING",
                    f"Référence binlog absente : {metadata} manque pour un FULL réussi; "
                    "traitement complet conservé par sécurité.",
                )
                return None

            try:
                data = read_json(metadata)
                info = data.get("binlog_info")
                if not info or not info.get("file") or info.get("position") is None:
                    raise ValueError("champ binlog_info.file/position absent")
                parsed = parse_binlog_name(str(info["file"]))
                if not parsed:
                    raise ValueError(f"nom de binlog invalide: {info.get('file')!r}")
                # Valide aussi la position, même si le plancher de rétention
                # est calculé sur le numéro de fichier.
                int(info["position"])
            except Exception as exc:
                log(
                    "WARNING",
                    f"Référence binlog invalide pour le FULL réussi {full_dir}: {exc}; "
                    "traitement complet conservé par sécurité.",
                )
                return None

            refs.append(parsed)

    if not refs:
        return None

    prefixes = {prefix for prefix, _number in refs}
    if len(prefixes) != 1:
        log(
            "WARNING",
            "Impossible de limiter les binlogs à la rétention : "
            f"les FULL conservés référencent plusieurs préfixes {sorted(prefixes)}. "
            "Traitement complet conservé par sécurité.",
        )
        return None

    prefix = next(iter(prefixes))
    return prefix, min(number for _prefix, number in refs)


def purge_server_binlogs(reference_date: dt.date | None = None) -> str:
    """Purge les binlogs MariaDB antérieurs au plancher PITR retenu.

    La suppression est effectuée exclusivement par PURGE BINARY LOGS afin
    que MariaDB mette également à jour son index. En cas de doute, aucune
    suppression n'est effectuée.
    """
    reference_date = reference_date or dt.datetime.now().astimezone().date()
    floor = retained_binlog_floor(reference_date)
    if floor is None:
        log(
            "WARNING",
            "PURGE BINLOG SERVEUR ignorée : aucun plancher PITR fiable; "
            "les binlogs MariaDB sont conservés.",
        )
        return "SKIPPED"

    try:
        basename = mysql("SELECT @@GLOBAL.log_bin_basename;").strip()
        if not basename:
            raise RuntimeError("@@GLOBAL.log_bin_basename est vide")
        configured_dir = Path(basename).parent.resolve()
        expected_dir = MYSQL_BINLOG_DIR.resolve()
        if configured_dir != expected_dir:
            raise RuntimeError(
                f"Répertoire configuré ({configured_dir}) différent de "
                f"MYSQL_BINLOG_DIR ({expected_dir})"
            )

        output = mysql("SHOW BINARY LOGS;")
        names = [
            line.split("\t", 1)[0].strip()
            for line in output.splitlines() if line.strip()
        ]
        floor_name = f"{floor[0]}.{floor[1]:06d}"
        if floor_name not in names:
            log(
                "WARNING",
                f"PURGE BINLOG SERVEUR ignorée : le binlog PITR {floor_name} "
                "est absent de SHOW BINARY LOGS; aucun fichier n'est supprimé.",
            )
            return "SKIPPED"

        purge_count = names.index(floor_name)
        if purge_count == 0:
            log("INFO", f"PURGE BINLOG SERVEUR : aucun binlog antérieur à {floor_name}.")
            return "OK"

        # Un replica peut encore avoir besoin d'anciens journaux, même si son
        # thread SQL est arrêté : toute réplication déclarée bloque la purge.
        replication_checked = False
        replication_errors: list[str] = []
        for statement in ("SHOW ALL SLAVES STATUS;", "SHOW SLAVE STATUS;"):
            try:
                replication_output = mysql(statement)
                replication_checked = True
                if replication_output.strip():
                    log(
                        "WARNING",
                        "PURGE BINLOG SERVEUR ignorée : une réplication est déclarée; "
                        "vérifier les positions des replicas.",
                    )
                    return "SKIPPED"
                break
            except Exception as exc:
                replication_errors.append(str(exc))
        if not replication_checked:
            log(
                "WARNING",
                "PURGE BINLOG SERVEUR ignorée : impossible de vérifier la réplication; "
                + " | ".join(replication_errors),
            )
            return "SKIPPED"

        safe_name = floor_name.replace("\\", "\\\\").replace("'", "\\'")
        mysql(f"PURGE BINARY LOGS TO '{safe_name}';")
        log(
            "INFO",
            f"PURGE BINLOG SERVEUR SUCCESS : {purge_count} fichier(s) antérieur(s) "
            f"à {floor_name} purgé(s) par MariaDB; le binlog PITR et les suivants sont conservés.",
        )
        return "OK"
    except Exception as exc:
        log("ERROR", f"PURGE BINLOG SERVEUR échouée : {exc}")
        return "FAILED"


def name_is_needed(name: str, floor: tuple[str, int] | None) -> bool:
    """Conserve les binlogs à partir du plus ancien point de reprise retenu."""
    if floor is None:
        return True
    parsed = parse_binlog_name(name)
    if not parsed:
        return True
    prefix, number = parsed
    floor_prefix, floor_number = floor
    # Ne filtre que le préfixe de référence : en cas de rotation de préfixe,
    # mieux vaut conserver les autres fichiers plutôt que risquer une lacune.
    return prefix != floor_prefix or number >= floor_number


def find_unmanifested_local_binlogs(
    floor: tuple[str, int] | None,
    known_records: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """
    Repère les binlogs locaux utiles à la rétention mais absents des manifestes.

    Les doublons d'un même nom doivent avoir exactement la même taille et le
    même SHA-256. En cas de divergence, on arrête le traitement : choisir une
    copie arbitrairement pourrait masquer une corruption.
    """
    found: dict[str, dict[str, Any]] = {}
    if not BINLOG_ROOT.is_dir():
        return found

    daydirs = sorted(
        (p for p in BINLOG_ROOT.iterdir()
         if p.is_dir() and re.fullmatch(r"\d{4}-\d{2}-\d{2}", p.name)),
        key=lambda p: p.name,
    )

    for daydir in daydirs:
        for path in sorted(daydir.iterdir()):
            if not path.is_file() or not parse_binlog_name(path.name):
                continue
            name = path.name
            if name in known_records or not name_is_needed(name, floor):
                continue

            size = path.stat().st_size
            digest = sha256(path)
            previous = found.get(name)
            if previous:
                if previous["size"] != size or previous["sha256"] != digest:
                    raise RuntimeError(
                        f"Copies locales divergentes pour {name}: "
                        f"{previous['path']} et {path}. Aucune copie n'a été choisie."
                    )
                # Le parcours est chronologique : on conserve le premier emplacement.
                continue

            found[name] = {
                "path": path,
                "stored_day": daydir.name,
                "size": size,
                "sha256": digest,
            }

    return found


def register_unmanifested_local_binlogs(
    floor: tuple[str, int] | None,
    known_records: dict[str, dict[str, Any]],
    entries: dict[str, Any],
    service,
    gservice,
) -> int:
    """
    Répare l'inventaire des binlogs orphelins après vérification des deux clouds.

    upload_both vérifie le contenu distant (téléchargement + SHA-256) lorsqu'un
    fichier existe déjà, ou l'envoie lorsqu'il est absent. Le manifeste n'est
    complété qu'après confirmation des deux destinations.
    """
    orphaned = find_unmanifested_local_binlogs(floor, known_records)
    repaired = 0

    for name in sorted(orphaned, key=lambda n: parse_binlog_name(n)[1]):
        item = orphaned[name]
        local = item["path"]
        stored_day = item["stored_day"]

        k_parent = None
        if service is not None:
            k_parent = drive_tree(service, stored_day)["binlog_day"]

        g_parent = None
        if gservice is not None:
            g_parent = gdrive_tree(gservice, stored_day)["binlog_day"]

        # upload_both échoue si l'une des deux destinations n'est pas confirmée.
        remote = upload_both(local, k_parent, gservice, g_parent, name)
        meta = {
            "kdrive_file_id": remote["kdrive"]["id"],
            "google_drive_file_id": remote["google"]["id"],
            "drive_file_id": remote["kdrive"]["id"],
            "drive_name": name,
            "size": item["size"],
            "sha256": item["sha256"],
            "stored_day": stored_day,
        }
        entries[name] = meta
        known_records[name] = {"day": stored_day, **meta}
        repaired += 1
        log(
            "INFO",
            f"MANIFEST REPAIR OK | fichier={name} | stockage_local={stored_day} "
            "| kDrive et Google Drive vérifiés",
        )

    if repaired:
        log("INFO", f"MANIFEST REPAIR: {repaired} binlog(s) local(aux) réintégré(s)")
    return repaired


def run_binlog(day: str | None = None, hour: int | None = None, force: bool = False) -> str:
    now = dt.datetime.now().astimezone()
    day = day or now.date().isoformat()
    hour = now.hour if hour is None else hour

    root = BINLOG_ROOT / day
    root.mkdir(parents=True, exist_ok=True)

    marker = root / f"SUCCESS-{day}-{hour:02d}"

    if marker.exists() and not force:
        log("INFO", f"BINLOG {day} {hour:02d}h déjà SUCCESS -> SKIPPED")
        return "SKIPPED"

    # Une exécution forcée est volontairement distincte du créneau horaire
    # automatique : elle ne crée jamais un faux SUCCESS horaire.
    if force:
        manual_stamp = now.strftime("%Y%m%d-%H%M%S")
        manual_marker = root / f"SUCCESS-MANUAL-{manual_stamp}"
        suffix = 2
        while manual_marker.exists():
            manual_marker = root / f"SUCCESS-MANUAL-{manual_stamp}-{suffix}"
            suffix += 1

    try:
        # Initialisation indépendante des clouds : une panne OAuth Google
        # ne doit pas bloquer les transferts vers kDrive.
        service = None
        tree: dict[str, str] = {}
        try:
            service = drive()
            tree = drive_tree(service, day)
        except Exception as exc:
            log("ERROR", f"Préparation destination kDrive échouée pour BINLOG {day}: {exc}")
            service = None
            tree = {}

        gservice = None
        gtree: dict[str, str] = {}
        try:
            gservice = gdrive_service()
            gtree = gdrive_tree(gservice, day)
        except Exception as exc:
            log("ERROR", f"Préparation destination Google Drive échouée pour BINLOG {day}: {exc}")
            gservice = None
            gtree = {}

        # Le point de reprise le plus ancien des FULL encore retenus définit
        # la limite basse utile : les binlogs antérieurs ne sont pas revérifiés
        # ni retéléversés à chaque exécution.
        floor = retained_binlog_floor(now.date())
        if floor:
            log(
                "INFO",
                f"Rétention binlog : traitement à partir de {floor[0]}.{floor[1]:06d} "
                f"(référence du plus ancien FULL conservé)",
            )
        else:
            log(
                "WARNING",
                "Aucun point de reprise FULL exploitable dans la rétention : "
                "traitement complet des binlogs conservé par sécurité.",
            )

        # Inventaire léger : on ne calcule pas le SHA-256 de tout l'historique.
        # Les fichiers pertinents sont vérifiés individuellement plus bas.
        existing = collect_binlog_records(validate_files=False)
        existing = {
            name: meta for name, meta in existing.items()
            if name_is_needed(name, floor)
        }

        manifest = load_manifest(day)
        entries = manifest.setdefault("binlogs", {})
        # Élimine du manifeste courant les références antérieures au point de
        # reprise le plus ancien encore retenu.
        if floor:
            entries = {
                name: meta for name, meta in entries.items()
                if name_is_needed(name, floor)
            }
            manifest["binlogs"] = entries

        # Répare les fichiers locaux utiles mais absents de tous les manifestes.
        # Ils ne deviennent des références PITR qu'après vérification SHA-256
        # sur kDrive ET Google Drive.
        register_unmanifested_local_binlogs(
            floor, existing, entries, service, gservice
        )

        source_files = source_closed_binlogs()
        if floor:
            skipped_old = sum(not name_is_needed(src.name, floor) for src in source_files)
            if skipped_old:
                log("INFO", f"{skipped_old} binlog(s) antérieur(s) à la rétention ignoré(s)")
        for src in source_files:
            if not name_is_needed(src.name, floor):
                continue
            name = src.name

            # Vérification de stabilité du binlog source.
            st1 = src.stat()
            time.sleep(0.5)
            st2 = src.stat()

            if (
                st1.st_size != st2.st_size
                or st1.st_mtime_ns != st2.st_mtime_ns
            ):
                log(
                    "WARNING",
                    f"Binlog instable, report: {name}",
                )
                continue

            size = src.stat().st_size
            digest = sha256(src)

            # ----------------------------------------------------------------
            # CAS 1 : le binlog est déjà archivé dans une journée antérieure.
            # ----------------------------------------------------------------
            old = existing.get(name)

            if old:
                stored_day = old["day"]
                stored_path = BINLOG_ROOT / stored_day / name

                if not stored_path.exists():
                    raise RuntimeError(
                        f"Binlog canonique absent: {stored_path}"
                    )

                if (
                    stored_path.stat().st_size != size
                    or sha256(stored_path) != digest
                ):
                    raise RuntimeError(
                        f"Conflit de contenu pour {name}: "
                        f"le fichier source ne correspond pas "
                        f"au fichier canonique {stored_path}"
                    )

                # On ne recopie PAS le fichier dans root/.
                # Le manifest du jour courant référence l'emplacement canonique.
                # Si ses deux références cloud sont déjà connues et que les
                # métadonnées correspondent au fichier local vérifié, on les
                # réutilise : pas de téléchargement complet depuis les clouds.
                prior = entries.get(name, {})
                refs_valid = (
                    prior.get("stored_day") == stored_day
                    and prior.get("size") == size
                    and prior.get("sha256") == digest
                    and bool(prior.get("kdrive_file_id"))
                    and bool(prior.get("google_drive_file_id"))
                )

                if refs_valid:
                    kdrive_file_id = prior["kdrive_file_id"]
                    google_file_id = prior["google_drive_file_id"]
                    log("INFO", f"Références cloud réutilisées pour {name}")
                else:
                    # Chemin de réparation : si le manifest n'a pas les deux
                    # références valides, on conserve la vérification distante
                    # et l'upload idempotent existants.
                    k_parent_existing = None
                    try:
                        if service is not None:
                            k_parent_existing = drive_tree(service, stored_day)["binlog_day"]
                    except Exception as exc:
                        log("ERROR", f"Préparation dossier kDrive échouée pour {name}: {exc}")
                    g_parent_existing = None
                    try:
                        if gservice is not None:
                            g_parent_existing = gdrive_tree(gservice, stored_day)["binlog_day"]
                    except Exception as exc:
                        log("ERROR", f"Préparation dossier Google Drive échouée pour {name}: {exc}")
                    both_existing = upload_both(
                        stored_path,
                        k_parent_existing,
                        gservice,
                        g_parent_existing,
                        name,
                    )
                    kdrive_file_id = both_existing["kdrive"]["id"]
                    google_file_id = both_existing["google"]["id"]

                entries[name] = {
                    "kdrive_file_id": kdrive_file_id,
                    "google_drive_file_id": google_file_id,
                    "drive_file_id": kdrive_file_id,
                    "drive_name": old.get("drive_name", name),
                    "size": size,
                    "sha256": digest,
                    "stored_day": stored_day,
                }

                continue

            # ----------------------------------------------------------------
            # CAS 2 : nouveau binlog jamais archivé.
            # ----------------------------------------------------------------
            dst = root / name

            if dst.exists():
                if (
                    dst.stat().st_size != size
                    or sha256(dst) != digest
                ):
                    raise RuntimeError(
                        f"Conflit local pour {name}"
                    )
            else:
                shutil.copy2(src, dst)

            # Vérification après copie.
            if (
                dst.stat().st_size != size
                or sha256(dst) != digest
            ):
                raise RuntimeError(
                    f"Vérification SHA-256 échouée pour {name}"
                )

            remote = upload_both(
                dst, tree.get("binlog_day"), gservice, gtree.get("binlog_day"), name
            )

            entries[name] = {
                "kdrive_file_id": remote["kdrive"]["id"],
                "google_drive_file_id": remote["google"]["id"],
                "kdrive_file": remote["kdrive"]["id"],
                "drive_file_id": remote["kdrive"]["id"],
                "drive_name": name,
                "size": size,
                "sha256": digest,
                "stored_day": day,
            }

        manifest["updated_at"] = now_iso()

        # Vérifie que les noms de binlogs forment toujours une chaîne
        # séquentielle cohérente.
        validate_chain(entries)

        # Vérification des fichiers physiques correspondant aux entrées
        # du manifest.
        #
        # Un binlog peut maintenant être stocké dans une autre journée :
        # on utilise donc stored_day au lieu de supposer root/name.
        for name, meta in entries.items():
            stored_day = meta.get("stored_day", day)
            stored_path = BINLOG_ROOT / stored_day / name

            if not stored_path.exists():
                raise RuntimeError(
                    f"Manifest -> fichier local absent: {stored_path}"
                )

            if (
                stored_path.stat().st_size != int(meta["size"])
                or sha256(stored_path) != meta["sha256"]
            ):
                raise RuntimeError(
                    f"Manifest -> contenu local incohérent: "
                    f"{stored_path}"
                )

        write_json(manifest_path(day), manifest)

        # Purge serveur uniquement après confirmation du manifeste sur les deux
        # clouds. MariaDB supprime les fichiers physiques et met à jour son index.
        purge_result = purge_server_binlogs(now.date())
        if purge_result == "FAILED":
            raise RuntimeError("Purge des binlogs MariaDB échouée; marqueur SUCCESS non créé")

        # --------------------------------------------------------------------
        # Manifest horaire immuable.
        # --------------------------------------------------------------------
        if force:
            snapshot = (
                f"manifest-{day}-{hour:02d}-manual-{manual_stamp}.json"
            )
        else:
            snapshot = f"manifest-{day}-{hour:02d}.json"

        remote_manifest = upload_both(
            manifest_path(day), tree.get("binlog_day"), gservice, gtree.get("binlog_day"), snapshot
        )

        if force:
            manual_marker.write_text(
                f"{now_iso()}\n"
                f"manifest_kdrive={remote_manifest['kdrive']['id']}\n"
                f"manifest_google={remote_manifest['google']['id']}\n",
                encoding="utf-8",
            )
        else:
            marker.write_text(
                f"{now_iso()}\n"
                f"manifest_kdrive={remote_manifest['kdrive']['id']}\n"
                f"manifest_google={remote_manifest['google']['id']}\n",
                encoding="utf-8",
            )

        if force:
            log(
                "INFO",
                f"BINLOG MANUEL {day} {hour:02d}h SUCCESS "
                f"({manual_stamp})",
            )
        else:
            log(
                "INFO",
                f"BINLOG {day} {hour:02d}h SUCCESS",
            )

        return "SUCCESS"

    except Exception:
        log(
            "ERROR",
            f"Échec du BINLOG {day} {hour:02d}h",
        )
        raise


# ---------------------------------------------------------------------------
# Retention, PITR-aware
# ---------------------------------------------------------------------------

def retained_days(d: dt.date) -> list[str]:
    return [(d - dt.timedelta(days=i)).isoformat() for i in range(RETENTION_DAYS)]


def previous_days(d: dt.date) -> list[str]:
    return [(d - dt.timedelta(days=i)).isoformat() for i in range(1, RETENTION_DAYS)]


def full_success(day: str) -> bool:
    """Retourne True si le FULL quotidien est terminé avec SUCCESS."""
    return (FULL_ROOT / day / "SUCCESS").exists()


def manual_full_successes(day: str) -> int:
    """
    Compte les FULL manuels terminés avec SUCCESS pour une journée.

    Un FULL manuel est stocké dans full/YYYY-MM-DD/manual-*/SUCCESS.
    """
    root = FULL_ROOT / day

    if not root.is_dir():
        return 0

    count = 0
    for child in root.iterdir():
        if (
            child.is_dir()
            and child.name.startswith("manual-")
            and (child / "SUCCESS").is_file()
        ):
            count += 1

    return count


def manual_binlog_successes(day: str) -> int:
    """
    Compte les BINLOG manuels terminés avec SUCCESS pour une journée.

    Les marqueurs manuels sont de la forme :
      SUCCESS-MANUAL-YYYYMMDD-HHMMSS[-N]
    """
    root = BINLOG_ROOT / day

    if not root.is_dir():
        return 0

    return sum(
        1
        for marker in root.iterdir()
        if marker.is_file()
        and marker.name.startswith("SUCCESS-MANUAL-")
    )


def hourly_success_hours(day: str) -> set[int]:
    """
    Retourne les heures disposant d'un marqueur SUCCESS réel pour une journée.

    Cette fonction ne crée, ne modifie et ne supprime aucun marqueur.
    """
    root = BINLOG_ROOT / day

    if not root.is_dir():
        return set()

    hours: set[int] = set()

    for marker in root.iterdir():
        if not marker.is_file():
            continue

        match = HOURLY_SUCCESS_RE.fullmatch(marker.name)
        if not match:
            continue

        marker_day, marker_hour = match.groups()

        if marker_day != day:
            continue

        hours.add(int(marker_hour))

    return hours


def first_binlog_coverage_day() -> str | None:
    """
    Retourne la première journée pour laquelle un SUCCESS horaire existe.

    Cette journée correspond à la première journée réellement couverte
    par le système de sauvegarde.

    Aucun fichier n'est créé ou modifié.
    """
    if not BINLOG_ROOT.exists():
        return None

    days: list[str] = []

    for daydir in BINLOG_ROOT.iterdir():
        if not daydir.is_dir():
            continue

        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", daydir.name):
            continue

        if hourly_success_hours(daydir.name):
            days.append(daydir.name)

    return min(days) if days else None


def binlog_expected_hours(day: str) -> set[int]:
    """
    Retourne les créneaux horaires attendus pour une journée.

    Première journée de couverture :
        on commence au premier SUCCESS réel de cette journée.

    Toutes les journées suivantes :
        00h à 23h sont obligatoires.
    """
    hours = hourly_success_hours(day)

    if not hours:
        return set()

    first_day = first_binlog_coverage_day()

    if first_day == day:
        first_hour = min(hours)
        return set(range(first_hour, 24))

    return set(range(24))


def binlog_complete(day: str) -> bool:
    """
    Vérifie qu'une journée passée possède tous les créneaux attendus.
    """
    actual = hourly_success_hours(day)
    expected = binlog_expected_hours(day)

    if not actual or not expected:
        return False

    return expected.issubset(actual)


def full_binlog_reference(day: str) -> tuple[str, int] | None:
    p = FULL_ROOT / day / "backup.json"
    if not p.exists():
        return None
    data = read_json(p)
    x = data.get("binlog_info")
    if not x:
        return None
    return x["file"], int(x["position"])


def collect_binlog_records(validate_files: bool = True) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}

    if not BINLOG_ROOT.exists():
        return result

    # Parcours déterministe des journées.
    daydirs = sorted(
        (
            p
            for p in BINLOG_ROOT.iterdir()
            if p.is_dir()
            and re.fullmatch(r"\d{4}-\d{2}-\d{2}", p.name)
        ),
        key=lambda p: p.name,
    )

    for daydir in daydirs:
        manifest = daydir / "manifest.json"

        if not manifest.exists():
            continue

        m = read_json(manifest)

        for name, meta in m.get("binlogs", {}).items():
            # Les anciens manifests n'ont pas stored_day.
            # Dans ce cas, le fichier était nécessairement stocké
            # dans le dossier du manifest.
            stored_day = meta.get("stored_day", daydir.name)

            local = BINLOG_ROOT / stored_day / name

            if validate_files:
                if not local.exists():
                    raise RuntimeError(
                        f"Manifest sans fichier: {local}"
                    )

                if (
                    local.stat().st_size != int(meta["size"])
                    or sha256(local) != meta["sha256"]
                ):
                    raise RuntimeError(
                        f"Manifest/hash incorrect: {local}"
                    )

            # La première occurrence chronologique devient canonique.
            #
            # Les doublons historiques ne remplacent donc jamais
            # l'emplacement canonique déjà trouvé.
            if name in result:
                continue

            result[name] = {
                "day": stored_day,
                **meta,
            }

    return result


def protected_binlogs(retained: list[str]) -> set[str]:
    refs = [
        full_binlog_reference(day)
        for day in retained
    ]

    refs = [ref for ref in refs if ref]

    records = collect_binlog_records()

    protected: set[str] = set()

    for ref_file, _pos in refs:
        parsed = parse_binlog_name(ref_file)

        if not parsed:
            continue

        prefix, number = parsed

        for name in records:
            parsed_name = parse_binlog_name(name)

            if not parsed_name:
                continue

            name_prefix, name_number = parsed_name

            if (
                name_prefix == prefix
                and name_number >= number
            ):
                protected.add(name)

    return protected


def run_retention(dry_run: bool = False) -> str:
    """
    Applique la rétention en conservant les jours protégés.

    La complétude horaire est évaluée à partir du premier SUCCESS
    réel de chaque journée. Cela permet de gérer la première journée
    partielle après l'installation du service sans fabriquer de faux
    SUCCESS.

    Suppression :
      1. kDrive d'abord ;
      2. local ensuite ;
      3. aucune suppression locale si kDrive échoue.

    Les binlogs protégés par les FULL conservés sont déterminés
    par leur nom logique, puis leur journée de stockage canonique.
    """

    current = dt.date.today()
    retained = retained_days(current)

    incomplete: list[str] = []

    # ------------------------------------------------------------------
    # Vérification de complétude des journées encore protégées.
    # ------------------------------------------------------------------
    for day in previous_days(current):
        if day not in retained:
            continue

        if not full_success(day):
            incomplete.append(
                f"{day}: FULL incomplet"
            )

        if not binlog_complete(day):
            actual = hourly_success_hours(day)

            if not actual:
                incomplete.append(
                    f"{day}: BINLOG absent"
                )
            else:
                first_hour = min(actual)

                expected_count = 24 - first_hour

                actual_count = len(
                    {
                        hour
                        for hour in actual
                        if first_hour <= hour <= 23
                    }
                )

                if actual_count < expected_count:
                    incomplete.append(
                        f"{day}: BINLOG "
                        f"{actual_count}/{expected_count}h depuis "
                        f"{first_hour:02d}h"
                    )

    if incomplete:
        message = (
            "RETENTION SKIPPED: "
            + "; ".join(incomplete)
        )

        log("WARNING", message)

        return "SKIPPED"

    # ------------------------------------------------------------------
    # Détermination des binlogs protégés.
    # ------------------------------------------------------------------
    protected = protected_binlogs(retained)

    records = collect_binlog_records()

    # Garde-fou : un binlog local requis par un FULL conservé mais absent des
    # manifestes ne doit jamais être supprimé par la rétention. Il sera
    # réintégré après vérification des deux clouds lors du prochain run_binlog.
    retention_floor = retained_binlog_floor(current)
    unmanifested = find_unmanifested_local_binlogs(retention_floor, records)
    if unmanifested:
        names = ", ".join(sorted(unmanifested, key=lambda n: parse_binlog_name(n)[1]))
        message = (
            "RETENTION SKIPPED: binlog(s) local(aux) requis mais non référencés "
            f"dans les manifestes: {names}. Exécuter un BINLOG pour réparer "
            "l'inventaire avant toute rétention."
        )
        log("WARNING", message)
        return "SKIPPED"

    # ------------------------------------------------------------------
    # Liste des journées BINLOG réellement présentes.
    #
    # IMPORTANT :
    # on ne mélange jamais les noms de fichiers binlog avec les
    # noms de journées.
    # ------------------------------------------------------------------
    binlog_days: set[str] = set()

    if BINLOG_ROOT.exists():
        for path in BINLOG_ROOT.iterdir():
            if (
                path.is_dir()
                and re.fullmatch(
                    r"\d{4}-\d{2}-\d{2}",
                    path.name,
                )
            ):
                binlog_days.add(path.name)

    candidates: list[tuple[str, str]] = []

    for day in sorted(binlog_days):
        if day in retained:
            continue

        candidates.append(("binlog", day))

    # ------------------------------------------------------------------
    # Journées FULL à supprimer.
    # ------------------------------------------------------------------
    if FULL_ROOT.exists():
        for day_path in sorted(FULL_ROOT.iterdir()):
            if not day_path.is_dir():
                continue

            day = day_path.name

            if not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}",
                day,
            ):
                continue

            if day in retained:
                continue

            candidates.append(("full", day))

    if not candidates:
        log("INFO", "RETENTION: rien à supprimer")
        return "OK"

    # ------------------------------------------------------------------
    # Mode dry-run : aucune suppression.
    # ------------------------------------------------------------------
    if dry_run:
        for kind, day in candidates:
            log(
                "INFO",
                f"RETENTION DRY-RUN: suppression prévue "
                f"{kind}/{day}",
            )

        return "OK"

    service = drive()
    gservice = gdrive_service()

    # ------------------------------------------------------------------
    # Suppression des journées BINLOG.
    # ------------------------------------------------------------------
    for kind, day in candidates:
        if kind != "binlog":
            continue

        local = BINLOG_ROOT / day

        # Déterminer si cette journée contient des binlogs protégés
        # qui doivent rester disponibles.
        day_protected = False

        if local.exists():
            for name in protected:
                meta = records.get(name)

                if not meta:
                    continue

                if meta.get("day") == day:
                    day_protected = True
                    break

        if day_protected:
            log(
                "INFO",
                f"RETENTION: conservation binlog/{day} "
                f"(binlogs PITR protégés)",
            )
            continue

        folder_id = remote_day_folder(
            service,
            "binlog",
            day,
        )

        g_folder_id = gdrive_remote_day_folder(gservice, "binlog", day)
        try:
            if folder_id:
                log("INFO", f"RETENTION: suppression kDrive binlog/{day}")
                delete_remote_folder_contents(service, folder_id)
            if g_folder_id:
                log("INFO", f"RETENTION: suppression Google Drive binlog/{day}")
                gdrive_delete_remote_folder_contents(gservice, g_folder_id)
        except Exception as e:
            log("ERROR", f"RETENTION: échec suppression distante binlog/{day}: {e}")
            return "FAILED"

        if local.exists():
            shutil.rmtree(local)

            log(
                "INFO",
                f"RETENTION: suppression locale "
                f"binlog/{day}",
            )

    # ------------------------------------------------------------------
    # Suppression des FULL.
    # ------------------------------------------------------------------
    for kind, day in candidates:
        if kind != "full":
            continue

        folder_id = remote_day_folder(
            service,
            "full",
            day,
        )

        g_folder_id = gdrive_remote_day_folder(gservice, "full", day)
        try:
            if folder_id:
                log("INFO", f"RETENTION: suppression kDrive full/{day}")
                delete_remote_folder_contents(service, folder_id)
            if g_folder_id:
                log("INFO", f"RETENTION: suppression Google Drive full/{day}")
                gdrive_delete_remote_folder_contents(gservice, g_folder_id)
        except Exception as e:
            log("ERROR", f"RETENTION: échec suppression distante full/{day}: {e}")
            return "FAILED"

        local = FULL_ROOT / day

        if local.exists():
            shutil.rmtree(local)

            log(
                "INFO",
                f"RETENTION: suppression locale "
                f"full/{day}",
            )

    log("INFO", "RETENTION SUCCESS")

    return "OK"


# ---------------------------------------------------------------------------
# Status
# ---------------------------------------------------------------------------


def status_text() -> str:
    """
    Construit la sortie complète de la commande `status`.

    Cette fonction ne crée, ne modifie et ne supprime aucun fichier.
    Les sauvegardes manuelles --force sont affichées explicitement comme
    MANUAL-OK afin de ne pas les confondre avec la couverture horaire.
    """
    lines: list[str] = []

    lines.append("=== MariaDB kDrive API Backup v3 ===")
    lines.append(f"Host: {HOST}")
    lines.append(f"Now: {now_iso()}")

    try:
        lines.append(f"MariaDB: {mysql_version()}")
    except Exception as e:
        lines.append(f"MariaDB: ERREUR ({e})")

    current = dt.date.today()
    current_hour = dt.datetime.now().astimezone().hour
    first_day = first_binlog_coverage_day()

    for offset in range(RETENTION_DAYS):
        day_date = current - dt.timedelta(days=offset)
        day = day_date.isoformat()

        daily_full_ok = full_success(day)
        manual_full_count = manual_full_successes(day)

        if daily_full_ok:
            full_state = "OK"
        elif manual_full_count:
            full_state = f"MANUAL-OK ({manual_full_count} sauvegarde)"
            if manual_full_count > 1:
                full_state = f"MANUAL-OK ({manual_full_count} sauvegardes)"
        else:
            full_state = "MISSING"

        hours = hourly_success_hours(day)
        manual_binlog_count = manual_binlog_successes(day)

        if not hours:
            if manual_binlog_count:
                label = "sauvegarde" if manual_binlog_count == 1 else "sauvegardes"
                binlog_state = (
                    f"MANUAL-OK ({manual_binlog_count} {label})"
                )
            else:
                binlog_state = "INCOMPLETE"
        else:
            expected = binlog_expected_hours(day)

            if day == current.isoformat():
                # Pour aujourd'hui, on ne considère pas comme manquantes
                # les heures futures.
                first_hour = min(expected)

                expected_today = {
                    h for h in expected
                    if first_hour <= h <= current_hour
                }

                actual_today = hours & expected_today

                if expected_today and expected_today.issubset(actual_today):
                    if first_day == day:
                        binlog_state = (
                            f"PARTIAL-COVERAGE "
                            f"({len(actual_today)}/{len(expected_today)}h "
                            f"depuis {first_hour:02d}h)"
                        )
                    else:
                        binlog_state = (
                            f"PARTIAL-DAY "
                            f"({len(actual_today)}/{len(expected_today)}h)"
                        )
                else:
                    binlog_state = (
                        f"INCOMPLETE "
                        f"({len(actual_today)}/{len(expected_today)}h)"
                    )

            elif binlog_complete(day):
                if first_day == day:
                    binlog_state = (
                        f"OK-COVERAGE "
                        f"({len(expected)}/{len(expected)}h depuis "
                        f"{min(expected):02d}h)"
                    )
                else:
                    binlog_state = "OK"

            else:
                actual = len(hours & expected)

                binlog_state = (
                    f"INCOMPLETE "
                    f"({actual}/{len(expected)}h)"
                )

            # Une sauvegarde manuelle supplémentaire existe en plus
            # de la couverture horaire éventuelle.
            if manual_binlog_count:
                label = (
                    "sauvegarde manuelle"
                    if manual_binlog_count == 1
                    else "sauvegardes manuelles"
                )
                binlog_state += f" + {manual_binlog_count} {label}"

        reference = full_binlog_reference(day)

        lines.append(
            f"{day}: "
            f"FULL={full_state} "
            f"BINLOG={binlog_state} "
            f"PITR={reference or 'none'}"
        )

    records = collect_binlog_records()

    try:
        chain_floor = retained_binlog_floor(current)
        chain_records = {
            name: meta for name, meta in records.items()
            if name_is_needed(name, chain_floor)
        }
        validate_chain(chain_records, chain_floor)
        lines.append(
            f"Binlog chain: OK ({len(chain_records)} fichiers utiles à la rétention)"
        )
    except Exception as e:
        lines.append(f"Binlog chain: ERROR ({e})")

    return "\n".join(lines)


def run_status() -> None:
    print(status_text())


# ---------------------------------------------------------------------------
# Email
# ---------------------------------------------------------------------------

def email(subject: str, body: str) -> None:
    """Envoie les notifications via msmtp en texte brut et HTML."""
    msmtp = shutil.which("msmtp")
    try:
        settings = load_settings()
        email_cfg = settings.get("email", {})
        sender = str(email_cfg.get("sender", "")).strip()
        recipients = email_cfg.get("recipients", [])
        if isinstance(recipients, str):
            recipients = [x.strip() for x in recipients.split(",") if x.strip()]
        if not isinstance(recipients, list):
            raise RuntimeError("email.recipients doit être une liste d'adresses")
        recipients = [str(x).strip() for x in recipients if str(x).strip()]
        if not sender or "@" not in sender or not recipients or any("@" not in x for x in recipients):
            raise RuntimeError("email.sender et email.recipients doivent contenir des adresses valides")
    except Exception as exc:
        log("WARNING", f"Configuration email invalide ({SETTINGS_FILE}) : {exc}; notification ignorée")
        return

    if not msmtp:
        log("WARNING", "msmtp absent: email non envoyé")
        return

    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText
    from email.header import Header

    #### TLA - 04/12/2026 - DEBUT - Ajout de ce bloque suite aux blocages des e-mails consideres comme des spams ###
    from email.utils import make_msgid, formatdate
    #### TLA - 04/12/2026 - FIN - Ajout de ce bloque suite aux blocages des e-mails consideres comme des spams ###

    html_lines = []
    for line in body.splitlines():
        escaped = html.escape(line)
        upper = line.upper()
        if "PITR - FICHIER BINLOG DE DÉPART" in upper or "IMPORTANT PITR :" in upper:
            html_lines.append(
                '<div style="background-color:#fff200;color:#000000;'
                'font-weight:bold;padding:6px 8px;margin:3px 0">'
                f'{escaped}</div>'
            )
        elif "TRANSFERT" in upper and ("ECHEC" in upper or "ÉCHEC" in upper or "FAILED" in upper):
            html_lines.append(f'<div style="color:#c00000;font-weight:bold">{escaped}</div>')
        elif "TRANSFERT" in upper and (" OK" in upper or upper.rstrip().endswith("OK") or "SUCCESS" in upper):
            html_lines.append(f'<div style="color:#008000;font-weight:bold">{escaped}</div>')
        else:
            html_lines.append(f'<div>{escaped or "&nbsp;"}</div>')

    html_body = (
        '<html><body style="font-family:Arial,sans-serif;font-size:14px">'
        + "".join(html_lines)
        + "</body></html>"
    )
    msg = MIMEMultipart("alternative")
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)

    #### TLA - 04/12/2026 - DEBUT - Ajout de ce bloque suite aux blocages des e-mails consideres comme des spams ###
    from email.utils import make_msgid, formatdate
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid()
    #### TLA - 04/12/2026 - FIN - Ajout de ce bloque suite aux blocages des e-mails consideres comme des spams ###

    msg["Subject"] = str(Header(subject, "utf-8"))
    msg.attach(MIMEText(body, "plain", "utf-8"))
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    try:
        account = str(email_cfg.get("msmtp_account", "ovh")).strip() or "ovh"
        result = subprocess.run(
            [msmtp, "-a", account, "-t"],
            input=msg.as_string(),
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )

        if result.returncode == 0:
            log("INFO", "Email notification envoyée via msmtp")
            return

        error = (result.stderr or result.stdout or "").strip()
        log("WARNING", f"msmtp échec envoi email (code={result.returncode}): {error}")

    except subprocess.TimeoutExpired:
        log("WARNING", "msmtp timeout: email non envoyé")
    except Exception as e:
        log("WARNING", f"Erreur msmtp ignorée: {e}")


def pitr_subject_suffix(mode: str) -> str:
    """Ajoute les coordonnées de départ PITR au sujet des emails FULL."""
    if mode != "full":
        return ""
    for line in RUN_LOG_LINES:
        match = re.search(
            r"PITR - fichier BINLOG de départ pour cette FULL : (\S+) \| position de départ : (\d+)",
            line,
            flags=re.IGNORECASE,
        )
        if match:
            return f" | PITR {match.group(1)}@{match.group(2)} + suivants"
    return " | PITR coordonnées indisponibles"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["full", "binlog", "wordpress", "retention", "status", "authorize-google"])
    ap.add_argument("--day")
    ap.add_argument("--hour", type=int)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument(
        "--force",
        action="store_true",
        help="autorise un FULL/BINLOG manuel supplémentaire",
    )
    args = ap.parse_args()

    if args.hour is not None and not 0 <= args.hour <= 23:
        ap.error("--hour doit être entre 0 et 23")

    if args.mode == "authorize-google":
        try:
            authorize_google()
            return 0
        except Exception as exc:
            print(f"Échec de l'autorisation Google : {exc}", file=sys.stderr, flush=True)
            return 1

    if args.mode == "status":
        try:
            status = status_text()
        except Exception as e:
            email(
                "[BACKUP] FAILED - STATUS",
                f"Mode: status\n"
                f"Résultat: FAILED\n"
                f"Serveur: {HOST}\n"
                f"Date: {now_iso()}\n"
                f"Erreur: {e}\n",
            )
            return 1

        print(status)
        email(
            "[BACKUP] SUCCESS - STATUS",
            f"Mode: status\n"
            f"Résultat: SUCCESS\n"
            f"Serveur: {HOST}\n"
            f"Date: {now_iso()}\n\n"
            f"===== STATUS =====\n"
            f"{status}\n",
        )
        return 0

    RUN_LOG_LINES.clear()
    acquire_lock()
    result = "FAILED"

    try:
        if args.mode == "full":
            result = run_full(args.day, args.force)
        elif args.mode == "binlog":
            result = run_binlog(args.day, args.hour, args.force)
        elif args.mode == "wordpress":
            if args.force:
                ap.error("--force n'est pas nécessaire pour wordpress; chaque exécution crée une archive horodatée")
            result = run_wordpress(args.day, args.force)
        else:
            if args.force:
                ap.error("--force n'est disponible que pour full et binlog")
            result = run_retention(args.dry_run)

        if result == "FAILED":
            status = status_text()

            email(
                f"[BACKUP] {result} - {args.mode.upper()}{pitr_subject_suffix(args.mode)}",
                f"Mode: {args.mode}\n"
                f"Résultat: {result}\n"
                f"Serveur: {HOST}\n"
                f"Date: {now_iso()}\n\n"
                f"===== DÉTAILS DE CETTE EXÉCUTION =====\n"
                f"{chr(10).join(RUN_LOG_LINES) if RUN_LOG_LINES else 'Aucun détail de journalisation.'}\n\n"
                f"===== STATUS =====\n"
                f"{status}\n",
            )
        return 0 if result in ("SUCCESS", "SKIPPED") else 1

    except Exception as e:
        log("ERROR", f"{args.mode.upper()} FAILED: {e}")

        try:
            status = status_text()
        except Exception as status_error:
            status = f"STATUS indisponible: {status_error}"

        email(
            f"[BACKUP] FAILED - {args.mode.upper()}{pitr_subject_suffix(args.mode)}",
            f"Mode: {args.mode}\n"
            f"Résultat: FAILED\n"
            f"Serveur: {HOST}\n"
            f"Date: {now_iso()}\n"
            f"Erreur: {e}\n\n"
            f"===== DÉTAILS DE CETTE EXÉCUTION =====\n"
            f"{chr(10).join(RUN_LOG_LINES) if RUN_LOG_LINES else 'Aucun détail de journalisation.'}\n\n"
            f"===== STATUS =====\n"
            f"{status}\n",
        )
        return 1
    finally:
        release_lock()


if __name__ == "__main__":
    sys.exit(main())
