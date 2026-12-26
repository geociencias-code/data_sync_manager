import os
import re
import sqlite3
import json
import logging
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple, Union
from contextlib import contextmanager

from app.config import DB_PATH

logger = logging.getLogger("sync_app.database")

@contextmanager
def get_db():
    """Context manager for SQLite connections with WAL mode and row factory."""
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    try:
        yield conn
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()

def init_db():
    """Initializes the database schema and default records."""
    with get_db() as conn:
        cursor = conn.cursor()
        
        # 1. Settings table (key-value store for remotes & scheduler configuration)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # 2. Files mapped from source (SFTP)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id INTEGER,
                task_alias TEXT,
                file_path TEXT NOT NULL,
                file_name TEXT NOT NULL,
                file_size INTEGER NOT NULL DEFAULT 0,
                mod_time TEXT,
                status TEXT NOT NULL DEFAULT 'pending', -- 'pending', 'transferring', 'completed', 'error'
                error_message TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                first_mapped_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_attempt_at TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMP
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_status ON files(status);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_path ON files(file_path);")

        # Column migration check for files
        cursor.execute("PRAGMA table_info(files);")
        cols = [c["name"] for c in cursor.fetchall()]
        if "updated_at" not in cols:
            cursor.execute("ALTER TABLE files ADD COLUMN updated_at TIMESTAMP;")
        if "task_id" not in cols:
            cursor.execute("ALTER TABLE files ADD COLUMN task_id INTEGER;")
        if "task_alias" not in cols:
            cursor.execute("ALTER TABLE files ADD COLUMN task_alias TEXT;")
        if "progress_pct" not in cols:
            cursor.execute("ALTER TABLE files ADD COLUMN progress_pct REAL DEFAULT 0.0;")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_alias ON files(task_alias);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_task_id ON files(task_id);")

        # Performance indexes for massive file sets (25k+ files)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_status_size ON files(status, file_size);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_task_status_size ON files(task_id, status, file_size);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_alias_status_size ON files(task_alias, status, file_size);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_status_id_desc ON files(status, id DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_task_status_id ON files(task_id, status, id DESC);")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_files_task_filepath ON files(task_id, file_path);")
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_files_status_priority_id ON files(
                (CASE status 
                    WHEN 'transferring' THEN 1 
                    WHEN 'error' THEN 2 
                    WHEN 'pending' THEN 3 
                    ELSE 4 
                END), 
                id DESC
            );
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_files_alias_status_prio ON files(
                task_alias, 
                (CASE status 
                    WHEN 'transferring' THEN 1 
                    WHEN 'error' THEN 2 
                    WHEN 'pending' THEN 3 
                    ELSE 4 
                END), 
                id DESC
            );
        """)

        # 2.1 Multi-Task sync_tasks table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sync_tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                alias TEXT NOT NULL UNIQUE,          -- ej. 'STRAIN', 'FBE'
                description TEXT,
                source_type TEXT NOT NULL DEFAULT 'sftp',
                source_host TEXT NOT NULL DEFAULT '',
                source_port TEXT NOT NULL DEFAULT '22',
                source_user TEXT NOT NULL DEFAULT '',
                source_pass TEXT DEFAULT '',
                source_key_file TEXT DEFAULT '',
                source_path TEXT DEFAULT '',         -- ej. 'datos/strain' o 'datos/fbe'
                dest_type TEXT NOT NULL DEFAULT 's3',
                s3_provider TEXT DEFAULT 'AWS',
                s3_bucket TEXT DEFAULT '',
                s3_access_key TEXT DEFAULT '',
                s3_secret_key TEXT DEFAULT '',
                s3_region TEXT DEFAULT 'us-east-1',
                s3_endpoint TEXT DEFAULT '',
                s3_path TEXT DEFAULT '',             -- ej. 'backup/strain'
                ftp_host TEXT DEFAULT '',
                ftp_port TEXT DEFAULT '21',
                ftp_user TEXT DEFAULT '',
                ftp_pass TEXT DEFAULT '',
                ftp_path TEXT DEFAULT '',
                date_from TEXT DEFAULT '',
                date_to TEXT DEFAULT '',
                organize_by_date INTEGER NOT NULL DEFAULT 1, -- Organizar archivos en subcarpetas YYYY-MM-DD/HH
                max_files_per_cycle INTEGER NOT NULL DEFAULT 0, -- Límite de archivos por ciclo (0 = todos)
                max_concurrent_transfers INTEGER NOT NULL DEFAULT 1, -- Transferencias simultáneas en paralelo (1-20)
                sync_interval INTEGER NOT NULL DEFAULT 60,
                min_file_age INTEGER NOT NULL DEFAULT 2,   -- minutos mínimos de antigüedad antes de sincronizar
                recursive_scan INTEGER NOT NULL DEFAULT 1,
                auto_start INTEGER NOT NULL DEFAULT 1,
                state TEXT NOT NULL DEFAULT 'stopped', -- 'running', 'paused', 'stopped'
                is_syncing INTEGER NOT NULL DEFAULT 0,
                current_file TEXT,
                last_run TIMESTAMP,
                next_run TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_tasks_alias ON sync_tasks(alias);")

        # Migrate existing sync_tasks table if min_file_age or date filters are missing
        cursor.execute("PRAGMA table_info(sync_tasks)")
        sync_task_cols = [c["name"] for c in cursor.fetchall()]
        if "min_file_age" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN min_file_age INTEGER NOT NULL DEFAULT 2")
        if "date_from" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN date_from TEXT DEFAULT ''")
        if "date_to" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN date_to TEXT DEFAULT ''")
        if "organize_by_date" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN organize_by_date INTEGER NOT NULL DEFAULT 1")
        if "max_files_per_cycle" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN max_files_per_cycle INTEGER NOT NULL DEFAULT 0")
        if "max_concurrent_transfers" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN max_concurrent_transfers INTEGER NOT NULL DEFAULT 1")
        if "source_profile_id" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN source_profile_id INTEGER")
        if "dest_profile_id" not in sync_task_cols:
            cursor.execute("ALTER TABLE sync_tasks ADD COLUMN dest_profile_id INTEGER")

        # 2.2 Reusable General Connection Profiles (Source NAS / Destination S3 or FTP)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS connection_profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                role TEXT NOT NULL,                    -- 'source' o 'destination'
                conn_type TEXT NOT NULL DEFAULT 'sftp', -- 'sftp', 's3', 'ftp'
                host TEXT DEFAULT '',
                port TEXT DEFAULT '',
                username TEXT DEFAULT '',
                password TEXT DEFAULT '',
                key_file TEXT DEFAULT '',
                base_path TEXT DEFAULT '',             -- ej. 'NAS-A/ETESAL_Acajutla'
                s3_provider TEXT DEFAULT 'Other',
                s3_access_key TEXT DEFAULT '',
                s3_secret_key TEXT DEFAULT '',
                s3_region TEXT DEFAULT 'us-east-1',
                s3_endpoint TEXT DEFAULT '',
                s3_bucket TEXT DEFAULT '',             -- bucket por defecto opcional
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_profiles_role ON connection_profiles(role);")

        # 3. Task state & Scheduler control table (holds singleton record id=1)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS task_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                state TEXT NOT NULL DEFAULT 'stopped', -- 'running', 'paused', 'stopped'
                is_syncing INTEGER NOT NULL DEFAULT 0,
                current_file TEXT,
                last_run TIMESTAMP,
                next_run TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cursor.execute("""
            INSERT OR IGNORE INTO task_state (id, state, is_syncing, current_file)
            VALUES (1, 'stopped', 0, NULL);
        """)

        # 4. Sync history table (record of each sync cycle)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sync_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                finished_at TIMESTAMP,
                status TEXT NOT NULL, -- 'completed', 'failed', 'stopped', 'interrupted'
                files_discovered INTEGER DEFAULT 0,
                files_transferred INTEGER DEFAULT 0,
                files_failed INTEGER DEFAULT 0,
                message TEXT
            );
        """)

        # 5. Application logs table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS system_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                level TEXT NOT NULL DEFAULT 'INFO',
                message TEXT NOT NULL,
                details TEXT
            );
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_logs_time ON system_logs(timestamp);")

        # Default Settings if not existing
        default_settings = {
            "source_type": "sftp",
            "source_host": "",
            "source_port": "22",
            "source_user": "",
            "source_pass": "",
            "source_key_file": "",
            "source_path": "",
            "dest_type": "s3", # 's3' or 'ftp'
            # S3 settings
            "s3_provider": "AWS",
            "s3_bucket": "",
            "s3_access_key": "",
            "s3_secret_key": "",
            "s3_region": "us-east-1",
            "s3_endpoint": "",
            "s3_path": "",
            # FTP settings
            "ftp_host": "",
            "ftp_port": "21",
            "ftp_user": "",
            "ftp_pass": "",
            "ftp_path": "",
            # Scheduler settings
            "sync_interval": "60", # seconds
            "auto_start": "1", # 1 = true, 0 = false
            "recursive_scan": "1",
            "organize_by_date": "1", # Partition files into YYYY-MM-DD/HH
            "max_files_per_cycle": "0", # Max files per cycle (0 = all)
            "delete_source_after": "0",
            "max_retries": "3"
        }
        
        for k, v in default_settings.items():
            cursor.execute("""
                INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?);
            """, (k, v))

    logger.info("Database schema initialized successfully.")

# --- Settings Operations ---
def get_all_settings() -> Dict[str, str]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT key, value FROM settings")
        rows = cursor.fetchall()
        return {row["key"]: row["value"] for row in rows}

def update_settings(settings_dict: Dict[str, str]):
    with get_db() as conn:
        cursor = conn.cursor()
        for k, v in settings_dict.items():
            cursor.execute("""
                INSERT INTO settings (key, value, updated_at) 
                VALUES (?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP
            """, (k, str(v)))

# --- Reusable Connection Profiles & Path Resolution ---
def strip_base_path(base: Optional[str], path: Optional[str]) -> str:
    """
    Normalizes a task subpath when linked to a profile with a base_path:
    - Converts backslashes to '/'.
    - Removes leading slashes so the subpath stays strictly relative to base_path.
    - Strips base_path prefix if the user pasted or previously stored the full path.
    Example: strip_base_path('NAS-A/ETESAL_Acajutla', 'NAS-A/ETESAL_Acajutla/StrainRate') -> 'StrainRate'
    """
    raw_path = str(path or "").strip().replace("\\", "/")
    if not raw_path:
        return ""
    clean_path = raw_path.strip("/")
    clean_base = str(base or "").strip().replace("\\", "/").strip("/")
    if not clean_base:
        return clean_path
    if clean_path.lower() == clean_base.lower():
        return ""
    if clean_path.lower().startswith(clean_base.lower() + "/"):
        return clean_path[len(clean_base) + 1:].strip("/")
    return clean_path

def join_remote_path(base: Optional[str], sub: Optional[str]) -> str:
    """
    Cleanly joins a general profile base_path (e.g. 'NAS-A/ETESAL_Acajutla')
    with a task-specific subpath (e.g. 'FBE' or 'StrainRate').
    - Preserves leading '/' when base is absolute.
    - Treats a subpath starting with '/' as an explicit full-path override.
    - Avoids doubling if subpath already starts with base_path.
    """
    raw_base = str(base or "").strip().replace("\\", "/")
    raw_sub = str(sub or "").strip().replace("\\", "/")
    if not raw_sub:
        return raw_base
    if raw_sub.startswith("/"):
        return raw_sub
    if not raw_base:
        return raw_sub

    is_abs = raw_base.startswith("/")
    clean_base = raw_base.strip("/")
    clean_sub = raw_sub.strip("/")

    if not clean_base:
        return f"/{clean_sub}" if is_abs else clean_sub
    if clean_sub.lower() == clean_base.lower() or clean_sub.lower().startswith(clean_base.lower() + "/"):
        return f"/{clean_sub}" if is_abs else clean_sub

    joined = f"{clean_base}/{clean_sub}"
    return f"/{joined}" if is_abs else joined

def _normalize_profile_id(val: Any) -> Optional[int]:
    if val is None or val == "" or str(val).strip() in ("0", "none", "null", "None"):
        return None
    try:
        pid = int(val)
        return pid if pid > 0 else None
    except (ValueError, TypeError):
        return None

def get_all_profiles(role: Optional[str] = None) -> List[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        if role:
            cursor.execute("SELECT * FROM connection_profiles WHERE role = ? ORDER BY name ASC", (role.strip().lower(),))
        else:
            cursor.execute("SELECT * FROM connection_profiles ORDER BY role ASC, name ASC")
        profiles = [dict(r) for r in cursor.fetchall()]

        cursor.execute("""
            SELECT source_profile_id, dest_profile_id FROM sync_tasks
            WHERE source_profile_id IS NOT NULL OR dest_profile_id IS NOT NULL
        """)
        counts: Dict[int, int] = {}
        for row in cursor.fetchall():
            sp = row["source_profile_id"]
            dp = row["dest_profile_id"]
            if sp:
                counts[sp] = counts.get(sp, 0) + 1
            if dp:
                counts[dp] = counts.get(dp, 0) + 1

        for p in profiles:
            p["task_count"] = counts.get(p["id"], 0)
        return profiles

def get_profile_by_id(profile_id: int) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM connection_profiles WHERE id = ?", (int(profile_id),))
        row = cursor.fetchone()
        return dict(row) if row else None

def get_profile_by_name(name: str) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM connection_profiles WHERE LOWER(name) = LOWER(?)", (name.strip(),))
        row = cursor.fetchone()
        return dict(row) if row else None

def create_profile(data: Dict[str, Any]) -> int:
    role = str(data.get("role", "source") or "source").strip().lower()
    default_type = "sftp" if role == "source" else "s3"
    conn_type = str(data.get("conn_type", default_type) or default_type).strip().lower()
    default_port = "22" if conn_type == "sftp" else ("21" if conn_type == "ftp" else "")
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO connection_profiles (
                name, role, conn_type, host, port, username, password, key_file, base_path,
                s3_provider, s3_access_key, s3_secret_key, s3_region, s3_endpoint, s3_bucket
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            str(data.get("name", "") or "").strip(),
            role,
            conn_type,
            str(data.get("host", "") or "").strip(),
            str(data.get("port", default_port) or default_port).strip(),
            str(data.get("username", "") or "").strip(),
            data.get("password", "") or "",
            str(data.get("key_file", "") or "").strip(),
            str(data.get("base_path", "") or "").strip(),
            str(data.get("s3_provider", "Other") or "Other").strip(),
            str(data.get("s3_access_key", "") or "").strip(),
            data.get("s3_secret_key", "") or "",
            str(data.get("s3_region", "us-east-1") or "us-east-1").strip(),
            str(data.get("s3_endpoint", "") or "").strip(),
            str(data.get("s3_bucket", "") or "").strip(),
        ))
        return cursor.lastrowid

def update_profile(profile_id: int, data: Dict[str, Any]) -> bool:
    fields = [
        "name", "role", "conn_type", "host", "port", "username", "key_file", "base_path",
        "s3_provider", "s3_access_key", "s3_region", "s3_endpoint", "s3_bucket"
    ]
    updates = []
    params = []
    for f in fields:
        if f in data and data[f] is not None:
            updates.append(f"{f} = ?")
            val = data[f]
            if isinstance(val, str):
                val = val.strip()
            if f in ("role", "conn_type") and isinstance(val, str):
                val = val.lower()
            params.append(val)

    for secret_field in ("password", "s3_secret_key"):
        val = data.get(secret_field)
        if val is not None and val != "" and val != "********":
            updates.append(f"{secret_field} = ?")
            params.append(val)

    if not updates:
        return False

    updates.append("updated_at = CURRENT_TIMESTAMP")
    params.append(int(profile_id))
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(f"UPDATE connection_profiles SET {', '.join(updates)} WHERE id = ?", params)
        return cursor.rowcount > 0

def delete_profile(profile_id: int) -> bool:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM connection_profiles WHERE id = ?", (int(profile_id),))
        return cursor.rowcount > 0

def get_tasks_using_profile(profile_id: int) -> List[Dict[str, Any]]:
    pid = int(profile_id)
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT id, name, alias FROM sync_tasks WHERE source_profile_id = ? OR dest_profile_id = ?",
            (pid, pid)
        )
        return [dict(r) for r in cursor.fetchall()]

def resolve_task_config(task: Dict[str, Any], profiles_map: Optional[Dict[int, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """
    Resolves a task's effective source & destination credentials and full paths
    by inheriting from linked general connection_profiles when configured.
    Preserves raw task fields under 'raw_*' keys so editing a task never doubles base_path.
    """
    resolved = dict(task)
    resolved["raw_source_path"] = task.get("source_path") or ""
    resolved["raw_s3_bucket"] = task.get("s3_bucket") or ""
    resolved["raw_s3_path"] = task.get("s3_path") or ""
    resolved["raw_ftp_path"] = task.get("ftp_path") or ""
    resolved["source_profile_name"] = ""
    resolved["source_base_path"] = ""
    resolved["dest_profile_name"] = ""
    resolved["dest_base_path"] = ""

    sp_id = _normalize_profile_id(task.get("source_profile_id"))
    dp_id = _normalize_profile_id(task.get("dest_profile_id"))

    def _fetch_profile(pid: int) -> Optional[Dict[str, Any]]:
        if profiles_map is not None:
            return profiles_map.get(pid)
        return get_profile_by_id(pid)

    if sp_id:
        sp = _fetch_profile(sp_id)
        if sp:
            resolved["source_profile_name"] = sp.get("name") or ""
            resolved["source_base_path"] = sp.get("base_path") or ""
            resolved["source_type"] = sp.get("conn_type") or "sftp"
            resolved["source_host"] = sp.get("host") or ""
            resolved["source_port"] = sp.get("port") or "22"
            resolved["source_user"] = sp.get("username") or ""
            resolved["source_pass"] = sp.get("password") or ""
            resolved["source_key_file"] = sp.get("key_file") or ""
            resolved["source_path"] = join_remote_path(sp.get("base_path"), task.get("source_path"))

    if dp_id:
        dp = _fetch_profile(dp_id)
        if dp:
            d_type = (dp.get("conn_type") or "s3").lower()
            resolved["dest_profile_name"] = dp.get("name") or ""
            resolved["dest_base_path"] = dp.get("base_path") or ""
            resolved["dest_type"] = d_type
            if d_type == "s3":
                resolved["s3_provider"] = dp.get("s3_provider") or "Other"
                resolved["s3_access_key"] = dp.get("s3_access_key") or ""
                resolved["s3_secret_key"] = dp.get("s3_secret_key") or ""
                resolved["s3_region"] = dp.get("s3_region") or "us-east-1"
                resolved["s3_endpoint"] = dp.get("s3_endpoint") or ""
                task_bucket = str(task.get("s3_bucket") or "").strip()
                resolved["s3_bucket"] = task_bucket or (dp.get("s3_bucket") or "")
                resolved["s3_path"] = join_remote_path(dp.get("base_path"), task.get("s3_path"))
            else:
                resolved["ftp_host"] = dp.get("host") or ""
                resolved["ftp_port"] = dp.get("port") or "21"
                resolved["ftp_user"] = dp.get("username") or ""
                resolved["ftp_pass"] = dp.get("password") or ""
                resolved["ftp_path"] = join_remote_path(dp.get("base_path"), task.get("ftp_path"))

    return resolved

# --- Multi-Task Management Operations (Tasks Table) ---
def get_all_tasks() -> List[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM sync_tasks ORDER BY id ASC")
        tasks = [dict(row) for row in cursor.fetchall()]

        cursor.execute("SELECT * FROM connection_profiles")
        profiles_map = {row["id"]: dict(row) for row in cursor.fetchall()}
        
        # Fast single covering-index query for all tasks
        cursor.execute("""
            SELECT 
                task_id,
                COUNT(*) as total,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed,
                SUM(CASE WHEN status = 'transferring' THEN 1 ELSE 0 END) as transferring,
                SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) as error,
                SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) as pending,
                SUM(file_size) as total_size,
                SUM(CASE WHEN status = 'completed' THEN file_size ELSE 0 END) as completed_size
            FROM files 
            WHERE task_id IS NOT NULL
            GROUP BY task_id
        """)
        stats_map = {row["task_id"]: dict(row) for row in cursor.fetchall()}
        
        resolved_tasks = []
        for t in tasks:
            rt = resolve_task_config(t, profiles_map=profiles_map)
            s = stats_map.get(rt["id"], {})
            rt["total_files"] = s.get("total", 0)
            rt["completed_files"] = s.get("completed", 0)
            rt["transferring_files"] = s.get("transferring", 0)
            rt["error_files"] = s.get("error", 0)
            rt["pending_files"] = s.get("pending", 0)
            rt["total_size"] = s.get("total_size", 0)
            rt["completed_size"] = s.get("completed_size", 0)
            resolved_tasks.append(rt)
            
        return resolved_tasks

def get_task_by_id(task_id: int) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM sync_tasks WHERE id = ?", (task_id,))
        row = cursor.fetchone()
        if not row:
            return None
        task = dict(row)
        cursor.execute("SELECT * FROM connection_profiles")
        profiles_map = {r["id"]: dict(r) for r in cursor.fetchall()}
        return resolve_task_config(task, profiles_map=profiles_map)

def get_task_by_alias(alias: str) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM sync_tasks WHERE alias = ?", (alias.strip().upper(),))
        row = cursor.fetchone()
        if not row:
            return None
        task = dict(row)
        cursor.execute("SELECT * FROM connection_profiles")
        profiles_map = {r["id"]: dict(r) for r in cursor.fetchall()}
        return resolve_task_config(task, profiles_map=profiles_map)

def parse_iso_datetime(dt_str: Optional[str]) -> Optional[datetime]:
    """Parses ISO-8601 timestamps from rclone into UTC-aware datetime objects."""
    if not dt_str:
        return None
    try:
        s = dt_str.strip().replace("Z", "+00:00")
        if "." in s:
            base, rest = s.split(".", 1)
            tz_idx = -1
            for i, ch in enumerate(rest):
                if ch in ("+", "-"):
                    tz_idx = i
                    break
            if tz_idx != -1:
                micro = rest[:tz_idx][:6].ljust(6, "0")
                tz = rest[tz_idx:]
                s = f"{base}.{micro}{tz}"
            else:
                micro = rest[:6].ljust(6, "0")
                s = f"{base}.{micro}"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is not None:
            return dt.astimezone(timezone.utc)
        return dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None

def extract_datetime_from_filename(
    file_path_or_name: Optional[str], 
    fallback_mod_time: Optional[str] = None
) -> Optional[datetime]:
    """
    Extracts recording date and time directly from the filename or path.
    Prioritizes the exact timestamp encoded in the filename (e.g. Fbe_20261006T000038-0600_7914.h5),
    matching the hour and date visible in the file name, without being skewed by filesystem ModTime.
    Falls back to ModTime only if no date/time pattern is present in the filename.
    Returns a UTC-tagged nominal datetime for consistent range comparisons.
    """
    clean_path = str(file_path_or_name or "").strip()
    basename = os.path.basename(clean_path) if clean_path else ""

    # Check basename first so specific filename timestamps take precedence over parent folder names
    targets = [basename, clean_path] if basename and basename != clean_path else ([clean_path] if clean_path else [])

    for text in targets:
        # 1. Compact ISO in filename: 20261007T112738 (with optional .micro, -0600, Z, etc.)
        m = re.search(r'(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])T([01]\d|2[0-3])([0-5]\d)([0-5]\d)', text)
        if m:
            y, mo, d, h, mi, s = map(int, m.groups())
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)

        # 2. Separated full: 2026-10-07_11-27-38, 2026-10-07 11:27:38, 2026-10-07T11:27:38
        m = re.search(r'(20\d{2})[-_](0[1-9]|1[0-2])[-_](0[1-9]|[12]\d|3[01])[-_T\s]([01]\d|2[0-3])[:\-_]([0-5]\d)[:\-_]([0-5]\d)', text)
        if m:
            y, mo, d, h, mi, s = map(int, m.groups())
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)

        # 3. Compact with sep: 20261007_112738 or 20261007-112738
        m = re.search(r'(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])[-_T\s]([01]\d|2[0-3])([0-5]\d)([0-5]\d)', text)
        if m:
            y, mo, d, h, mi, s = map(int, m.groups())
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)

        # 4. Separated date and hour+minute: 2026-10-07_11-27 or 2026-10-07T11:27
        m = re.search(r'(20\d{2})[-_](0[1-9]|1[0-2])[-_](0[1-9]|[12]\d|3[01])[-_T\s]([01]\d|2[0-3])[:\-_]([0-5]\d)', text)
        if m:
            y, mo, d, h, mi = map(int, m.groups())
            return datetime(y, mo, d, h, mi, 0, tzinfo=timezone.utc)

        # 5. Continuous 14-digit timestamp: 20261007112738
        m = re.search(r'(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])([01]\d|2[0-3])([0-5]\d)([0-5]\d)', text)
        if m:
            y, mo, d, h, mi, s = map(int, m.groups())
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)

        # 6. Date followed by hour: 2026-10-07_11, 2026-10-07/11, 2026-10-07T11
        m = re.search(r'(20\d{2})[-_](0[1-9]|1[0-2])[-_](0[1-9]|[12]\d|3[01])[-_T/\s]([01]\d|2[0-3])', text)
        if m:
            y, mo, d, h = map(int, m.groups())
            return datetime(y, mo, d, h, 0, 0, tzinfo=timezone.utc)

    # 7. Date only in filename or path:
    for text in targets:
        m_date = re.search(r'(20\d{2})[-_](0[1-9]|1[0-2])[-_](0[1-9]|[12]\d|3[01])', text)
        if not m_date:
            m_date = re.search(r'(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])', text)
        if m_date:
            y, mo, d = map(int, m_date.groups())
            h, mi, s = 0, 0, 0
            if fallback_mod_time:
                m_h = re.search(r'[T\s]([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?', str(fallback_mod_time))
                if m_h:
                    h = int(m_h.group(1))
                    mi = int(m_h.group(2))
                    s = int(m_h.group(3)) if m_h.group(3) else 0
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)

    # 8. Complete fallback to fallback_mod_time
    if fallback_mod_time:
        m_mod = re.search(r'(20\d{2})[-_](0[1-9]|1[0-2])[-_](0[1-9]|[12]\d|3[01])[T\s]([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?', str(fallback_mod_time))
        if m_mod:
            y, mo, d, h, mi = map(int, m_mod.groups()[:5])
            s = int(m_mod.group(6)) if m_mod.group(6) else 0
            return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)
        iso_dt = parse_iso_datetime(fallback_mod_time)
        if iso_dt:
            return iso_dt

    return None

def parse_filter_datetime(val: Optional[Union[str, datetime]], is_end_of_day: bool = False) -> Optional[datetime]:
    """
    Parses date or datetime strings provided by the user for date filtering.
    - If date only ('YYYY-MM-DD'), sets time to 00:00:00 (or 23:59:59.999999 if is_end_of_day=True).
    - If datetime minute only ('YYYY-MM-DDTHH:mm'), sets time to HH:mm:00 (or HH:mm:59.999999 if is_end_of_day=True).
    - If datetime ('YYYY-MM-DDTHH:mm:ss'), preserves the time.
    Returns UTC-aware datetime matching nominal date and hour for consistent comparisons.
    """
    if not val:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(timezone.utc)
        return val.replace(tzinfo=timezone.utc)
    
    s = str(val).strip()
    if not s:
        return None
    
    # If date only (10 chars, e.g. "2026-09-02")
    if len(s) == 10 and s.count("-") == 2:
        if is_end_of_day:
            s += "T23:59:59.999999"
        else:
            s += "T00:00:00"
    elif is_end_of_day and len(s) == 16 and s.count(":") == 1 and "T" in s:
        s += ":59.999999"
            
    s = s.replace(" ", "T").replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is not None:
            return dt.astimezone(timezone.utc)
        return dt.replace(tzinfo=timezone.utc)
    except Exception:
        for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
            try:
                dt = datetime.strptime(s, fmt)
                if is_end_of_day and fmt == "%Y-%m-%d":
                    dt = dt.replace(hour=23, minute=59, second=59, microsecond=999999)
                elif is_end_of_day and fmt == "%Y-%m-%dT%H:%M":
                    dt = dt.replace(second=59, microsecond=999999)
                return dt.replace(tzinfo=timezone.utc)
            except Exception:
                continue
    return None

def create_task(data: Dict[str, Any]) -> int:
    alias = data.get("alias", "").strip().upper()
    sp_id = _normalize_profile_id(data.get("source_profile_id"))
    dp_id = _normalize_profile_id(data.get("dest_profile_id"))
    src_path_val = str(data.get("source_path", "") or "").strip()
    s3_path_val = str(data.get("s3_path", "") or "").strip()
    ftp_path_val = str(data.get("ftp_path", "") or "").strip()
    if sp_id:
        sp = get_profile_by_id(sp_id)
        if sp:
            src_path_val = strip_base_path(sp.get("base_path"), src_path_val)
    if dp_id:
        dp = get_profile_by_id(dp_id)
        if dp:
            s3_path_val = strip_base_path(dp.get("base_path"), s3_path_val)
            ftp_path_val = strip_base_path(dp.get("base_path"), ftp_path_val)
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO sync_tasks (
                name, alias, description,
                source_type, source_host, source_port, source_user, source_pass, source_key_file, source_path,
                dest_type, s3_provider, s3_bucket, s3_access_key, s3_secret_key, s3_region, s3_endpoint, s3_path,
                ftp_host, ftp_port, ftp_user, ftp_pass, ftp_path,
                date_from, date_to, organize_by_date, max_files_per_cycle, max_concurrent_transfers,
                sync_interval, min_file_age, recursive_scan, auto_start, state,
                source_profile_id, dest_profile_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            str(data.get("name", "") or "").strip() or f"Tarea {alias}",
            alias,
            str(data.get("description", "") or "").strip(),
            str(data.get("source_type", "sftp") or "sftp"),
            str(data.get("source_host", "") or "").strip(),
            str(data.get("source_port", "22") or "22").strip() or "22",
            str(data.get("source_user", "") or "").strip(),
            data.get("source_pass", "") or "",
            str(data.get("source_key_file", "") or "").strip(),
            src_path_val,
            str(data.get("dest_type", "s3") or "s3"),
            str(data.get("s3_provider", "AWS") or "AWS"),
            str(data.get("s3_bucket", "") or "").strip(),
            str(data.get("s3_access_key", "") or "").strip(),
            data.get("s3_secret_key", "") or "",
            str(data.get("s3_region", "us-east-1") or "us-east-1").strip(),
            str(data.get("s3_endpoint", "") or "").strip(),
            s3_path_val,
            str(data.get("ftp_host", "") or "").strip(),
            str(data.get("ftp_port", "21") or "21").strip() or "21",
            str(data.get("ftp_user", "") or "").strip(),
            data.get("ftp_pass", "") or "",
            ftp_path_val,
            str(data.get("date_from", "") or "").strip(),
            str(data.get("date_to", "") or "").strip(),
            1 if str(data.get("organize_by_date", "1")) in ("1", "true", "True") else 0,
            int(data.get("max_files_per_cycle", 0) or 0),
            int(data.get("max_concurrent_transfers", 1) or 1),
            int(data.get("sync_interval", 60) or 60),
            int(data.get("min_file_age", 2) or 2),
            1 if str(data.get("recursive_scan", "1")) in ("1", "true", "True") else 0,
            1 if str(data.get("auto_start", "1")) in ("1", "true", "True") else 0,
            "stopped",
            sp_id,
            dp_id
        ))
        return cursor.lastrowid

def update_task(task_id: int, data: Dict[str, Any]) -> bool:
    with get_db() as conn:
        cursor = conn.cursor()
        # Resolve effective profile IDs so linked paths are always stored strictly as relative subfolders
        cursor.execute("SELECT source_profile_id, dest_profile_id FROM sync_tasks WHERE id = ?", (task_id,))
        cur_row = cursor.fetchone()
        eff_sp_id = _normalize_profile_id(data["source_profile_id"]) if "source_profile_id" in data else (cur_row["source_profile_id"] if cur_row else None)
        eff_dp_id = _normalize_profile_id(data["dest_profile_id"]) if "dest_profile_id" in data else (cur_row["dest_profile_id"] if cur_row else None)
        sp_base = None
        dp_base = None
        if eff_sp_id:
            cursor.execute("SELECT base_path FROM connection_profiles WHERE id = ?", (eff_sp_id,))
            r = cursor.fetchone()
            sp_base = r["base_path"] if r else None
        if eff_dp_id:
            cursor.execute("SELECT base_path FROM connection_profiles WHERE id = ?", (eff_dp_id,))
            r = cursor.fetchone()
            dp_base = r["base_path"] if r else None

        fields = [
            "name", "alias", "description",
            "source_type", "source_host", "source_port", "source_user",
            "source_key_file", "source_path",
            "dest_type", "s3_provider", "s3_bucket", "s3_access_key", "s3_region", "s3_endpoint", "s3_path",
            "ftp_host", "ftp_port", "ftp_user", "ftp_path",
            "date_from", "date_to", "organize_by_date", "max_files_per_cycle", "max_concurrent_transfers",
            "sync_interval", "min_file_age", "recursive_scan", "auto_start",
            "source_profile_id", "dest_profile_id"
        ]
        updates = []
        params = []
        for f in fields:
            if f in data:
                val = data[f]
                if f in ("source_profile_id", "dest_profile_id"):
                    val = _normalize_profile_id(val)
                elif f == "source_path" and eff_sp_id:
                    val = strip_base_path(sp_base, val)
                elif f in ("s3_path", "ftp_path") and eff_dp_id:
                    val = strip_base_path(dp_base, val)
                elif f in ("date_from", "date_to"):
                    val = str(val or "").strip()
                elif f == "source_path" and eff_sp_id:
                    val = strip_base_path(sp_base, val)
                elif f in ("s3_path", "ftp_path") and eff_dp_id:
                    val = strip_base_path(dp_base, val)
                elif f in ("date_from", "date_to"):
                    val = str(val or "").strip()
                elif f == "alias" and val:
                    val = str(val).strip().upper()
                elif f in ("organize_by_date", "recursive_scan", "auto_start"):
                    val = 1 if str(val) in ("1", "true", "True") else 0
                elif f in ("max_files_per_cycle", "sync_interval", "min_file_age"):
                    val = int(val or 0)
                updates.append(f"{f} = ?")
                params.append(val)
                
        if data.get("source_pass") is not None and data.get("source_pass") != "":
            updates.append("source_pass = ?")
            params.append(data["source_pass"])
        if data.get("s3_secret_key") is not None and data.get("s3_secret_key") != "":
            updates.append("s3_secret_key = ?")
            params.append(data["s3_secret_key"])
        if data.get("ftp_pass") is not None and data.get("ftp_pass") != "":
            updates.append("ftp_pass = ?")
            params.append(data["ftp_pass"])
            
        updates.append("updated_at = CURRENT_TIMESTAMP")
        params.append(task_id)
        
        sql = f"UPDATE sync_tasks SET {', '.join(updates)} WHERE id = ?"
        cursor.execute(sql, params)
        
        if "alias" in data and data["alias"]:
            new_alias = data["alias"].strip().upper()
            cursor.execute("UPDATE files SET task_alias = ? WHERE task_id = ?", (new_alias, task_id))

        if "date_from" in data or "date_to" in data:
            cursor.execute("SELECT date_from, date_to FROM sync_tasks WHERE id = ?", (task_id,))
            t_row = cursor.fetchone()
            if t_row:
                d_from = t_row["date_from"]
                d_to = t_row["date_to"]
                dt_from = parse_filter_datetime(d_from, is_end_of_day=False) if d_from else None
                dt_to = parse_filter_datetime(d_to, is_end_of_day=True) if d_to else None
                if dt_from or dt_to:
                    cursor.execute("SELECT id, file_path, file_name, mod_time FROM files WHERE task_id = ? AND status = 'pending'", (task_id,))
                    pending = cursor.fetchall()
                    to_delete = []
                    for p in pending:
                        f_name = p["file_name"] or p["file_path"] or ""
                        f_dt = extract_datetime_from_filename(f_name, p["mod_time"])
                        if f_dt is None and p["mod_time"]:
                            f_dt = parse_iso_datetime(p["mod_time"])
                        if not f_dt:
                            to_delete.append(p["id"])
                        elif dt_from and f_dt < dt_from:
                            to_delete.append(p["id"])
                        elif dt_to and f_dt > dt_to:
                            to_delete.append(p["id"])
                    if to_delete:
                        # Delete in chunks of 500 to avoid SQLite SQL variable limits
                        for i in range(0, len(to_delete), 500):
                            chunk = to_delete[i:i + 500]
                            cursor.execute(f"DELETE FROM files WHERE id IN ({','.join(['?']*len(chunk))})", chunk)
            
        return cursor.rowcount > 0

def delete_task(task_id: int) -> bool:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM files WHERE task_id = ?", (task_id,))
        cursor.execute("DELETE FROM sync_tasks WHERE id = ?", (task_id,))
        return cursor.rowcount > 0

def set_task_runtime_state(
    task_id: int, 
    state: str, 
    is_syncing: Optional[bool] = None, 
    current_file: Optional[str] = None
):
    with get_db() as conn:
        cursor = conn.cursor()
        updates = ["state = ?", "updated_at = CURRENT_TIMESTAMP"]
        params = [state]
        if is_syncing is not None:
            updates.append("is_syncing = ?")
            params.append(1 if is_syncing else 0)
        if current_file is not None or is_syncing is False:
            updates.append("current_file = ?")
            params.append(current_file if is_syncing else None)
        params.append(task_id)
        cursor.execute(f"UPDATE sync_tasks SET {', '.join(updates)} WHERE id = ?", params)

def update_task_times(task_id: int, last_run: Optional[str] = None, next_run: Optional[str] = None):
    with get_db() as conn:
        cursor = conn.cursor()
        updates = []
        params = []
        if last_run:
            updates.append("last_run = ?")
            params.append(last_run)
        if next_run:
            updates.append("next_run = ?")
            params.append(next_run)
        if updates:
            params.append(task_id)
            cursor.execute(f"UPDATE sync_tasks SET {', '.join(updates)} WHERE id = ?", params)

def recover_tasks_from_crash() -> Dict[str, Any]:
    interrupted_count = 0
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) as count FROM files WHERE status = 'transferring'")
        row = cursor.fetchone()
        interrupted_count = row["count"] if row else 0
        if interrupted_count > 0:
            cursor.execute("""
                UPDATE files 
                SET status = 'pending', 
                    error_message = 'Interrumpido por reinicio o cierre. Reencolado automáticamente.',
                    updated_at = CURRENT_TIMESTAMP
                WHERE status = 'transferring'
            """)
            
        cursor.execute("UPDATE sync_tasks SET is_syncing = 0, current_file = NULL")
        cursor.execute("""
            SELECT id, alias, name, state, auto_start 
            FROM sync_tasks 
            WHERE auto_start = 1 OR state = 'running'
        """)
        tasks_to_resume = [dict(r) for r in cursor.fetchall()]
        
        return {
            "interrupted_files_recovered": interrupted_count,
            "tasks_to_resume": tasks_to_resume
        }

# --- Contingency & State Recovery Operations ---
def recover_from_crash() -> Dict[str, Any]:
    """
    Called upon application boot.
    1. Interrupted files in 'transferring' state are reset to 'pending'
       so they are retried automatically.
    2. Any broken sync_history record left open is marked 'interrupted'.
    3. Checks if the task was previously 'running' or if auto_start is enabled.
    """
    interrupted_count = 0
    with get_db() as conn:
        cursor = conn.cursor()
        
        # 1. Check transferring files
        cursor.execute("SELECT COUNT(*) as count FROM files WHERE status = 'transferring'")
        row = cursor.fetchone()
        interrupted_count = row["count"] if row else 0
        
        if interrupted_count > 0:
            cursor.execute("""
                UPDATE files 
                SET status = 'pending', 
                    progress_pct = 0.0,
                    error_message = 'Interrumpido por reinicio o cierre del sistema. Reencolado automáticamente.',
                    updated_at = CURRENT_TIMESTAMP
                WHERE status = 'transferring'
            """)
            cursor.execute("""
                INSERT INTO system_logs (level, message, details)
                VALUES (?, ?, ?)
            """, (
                "WARNING", 
                f"Contingencia: Se recuperaron {interrupted_count} archivo(s) interrumpidos por reinicio del sistema.",
                "Los archivos han sido devueltos al estado 'pending' para reanudar el envío."
            ))
            
        # 2. Update open sync history
        cursor.execute("""
            UPDATE sync_history 
            SET status = 'interrupted', 
                finished_at = CURRENT_TIMESTAMP, 
                message = 'Proceso interrumpido inesperadamente (reinicio de máquina o parada forzada)'
            WHERE finished_at IS NULL
        """)

        # 3. Reset is_syncing flag in task_state
        cursor.execute("""
            UPDATE task_state 
            SET is_syncing = 0, current_file = NULL 
            WHERE id = 1
        """)
        
        # 4. Check auto-start configuration & previous state
        cursor.execute("SELECT state FROM task_state WHERE id = 1")
        task_state_row = cursor.fetchone()
        prev_state = task_state_row["state"] if task_state_row else "stopped"
        
        cursor.execute("SELECT value FROM settings WHERE key = 'auto_start'")
        auto_start_row = cursor.fetchone()
        auto_start = (auto_start_row["value"] == "1") if auto_start_row else True
        
        should_auto_resume = auto_start or (prev_state == "running")
        
        return {
            "interrupted_files_recovered": interrupted_count,
            "previous_state": prev_state,
            "auto_start": auto_start,
            "should_auto_resume": should_auto_resume
        }

# --- File Operations ---
def map_task_files(
    task_id: int, 
    task_alias: str, 
    files_data: Optional[List[Dict[str, Any]]] = None,
    discovered_files: Optional[List[Dict[str, Any]]] = None,
    min_age_seconds: int = 120,
    allow_overwrite: bool = False,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None
) -> Tuple[int, int]:
    """
    Inserts newly discovered files for a specific task.
    - Uses fast in-memory dictionary lookup instead of 25k individual SQL queries.
    - If min_age_seconds > 0, skips files created/modified within that threshold
      (e.g. 2 minutes) so interrogator files are not read while being written.
    - If date_from and/or date_to are provided, only files within that range are processed.
    - If allow_overwrite is False (default), existing files in the database are NEVER overwritten.
    Returns (new_files_count, updated_files_count).
    """
    items_to_process = files_data if files_data is not None else (discovered_files or [])
    if not items_to_process:
        return 0, 0

    new_count = 0
    updated_count = 0
    clean_alias = task_alias.strip().upper() if task_alias else None
    now_utc = datetime.now(timezone.utc)
    
    dt_from = parse_filter_datetime(date_from, is_end_of_day=False) if date_from else None
    dt_to = parse_filter_datetime(date_to, is_end_of_day=True) if date_to else None
    
    with get_db() as conn:
        cursor = conn.cursor()
        # Fast bulk load of existing files for this task (takes ~30ms for 25k records)
        cursor.execute("SELECT file_path, id, file_size, mod_time, status FROM files WHERE task_id = ?", (task_id,))
        existing_map = {row["file_path"]: (row["id"], row["file_size"], row["mod_time"], row["status"]) for row in cursor.fetchall()}

        new_rows = []
        update_rows = []

        for item in items_to_process:
            path = item.get("Path")
            name = item.get("Name")
            size = item.get("Size", 0)
            mod_time = item.get("ModTime", "")
            
            if not path:
                continue

            mod_dt = parse_iso_datetime(mod_time) if mod_time else None

            # Check minimum age: ignore files younger than min_age_seconds (e.g. 2 minutes)
            if min_age_seconds > 0 and mod_dt is not None:
                age_seconds = (now_utc - mod_dt).total_seconds()
                if age_seconds < min_age_seconds:
                    continue

            # Date range filtering (date_from and/or date_to) based on filename timestamp
            if dt_from is not None or dt_to is not None:
                file_dt = extract_datetime_from_filename(name or path, mod_time)
                if file_dt is None:
                    file_dt = mod_dt
                if file_dt is None:
                    continue
                if dt_from is not None and file_dt < dt_from:
                    continue
                if dt_to is not None and file_dt > dt_to:
                    continue
                
            existing = existing_map.get(path)
            
            if existing is None:
                new_rows.append((task_id, clean_alias, path, name, size, mod_time))
            else:
                existing_id, ex_size, ex_mod_time, ex_status = existing
                if allow_overwrite and (ex_size != size or ex_mod_time != mod_time) and ex_status == "completed":
                    update_rows.append((size, mod_time, existing_id))

        if new_rows:
            cursor.executemany("""
                INSERT INTO files (task_id, task_alias, file_path, file_name, file_size, mod_time, status)
                VALUES (?, ?, ?, ?, ?, ?, 'pending')
            """, new_rows)
            new_count = len(new_rows)

        if update_rows:
            cursor.executemany("""
                UPDATE files 
                SET file_size = ?, mod_time = ?, status = 'pending', error_message = NULL, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, update_rows)
            updated_count = len(update_rows)
                    
    return new_count, updated_count

def map_discovered_files(files_data: List[Dict[str, Any]], allow_overwrite: bool = True) -> Tuple[int, int]:
    """Legacy singleton mapper for compatibility."""
    return map_task_files(1, "DEFAULT", files_data, min_age_seconds=0, allow_overwrite=allow_overwrite)

def get_pending_task_files(task_id: int, limit: int = 50, min_age_seconds: int = 0) -> List[sqlite3.Row]:
    with get_db() as conn:
        cursor = conn.cursor()
        if min_age_seconds > 0:
            now_utc = datetime.now(timezone.utc)
            cursor.execute("""
                SELECT * FROM files 
                WHERE task_id = ? AND status = 'pending' 
                ORDER BY id ASC
            """, (task_id,))
            rows = cursor.fetchall()
            ready_files = []
            for r in rows:
                mod_time = r["mod_time"]
                if mod_time:
                    mod_dt = parse_iso_datetime(mod_time)
                    if mod_dt:
                        age = (now_utc - mod_dt).total_seconds()
                        if age < min_age_seconds:
                            continue
                ready_files.append(r)
                if len(ready_files) >= limit:
                    break
            return ready_files
        else:
            cursor.execute("""
                SELECT * FROM files 
                WHERE task_id = ? AND status = 'pending' 
                ORDER BY id ASC 
                LIMIT ?
            """, (task_id, limit))
            return cursor.fetchall()

def get_pending_files(limit: int = 50) -> List[sqlite3.Row]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM files 
            WHERE status = 'pending' 
            ORDER BY id ASC 
            LIMIT ?
        """, (limit,))
        return cursor.fetchall()

def get_files_by_ids(file_ids: List[int]) -> List[Dict[str, Any]]:
    if not file_ids:
        return []
    placeholders = ",".join(["?"] * len(file_ids))
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(f"SELECT * FROM files WHERE id IN ({placeholders})", file_ids)
        return [dict(row) for row in cursor.fetchall()]

def get_file_by_path(file_path: str, task_id: Optional[int] = None) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        if task_id:
            cursor.execute("SELECT * FROM files WHERE file_path = ? AND task_id = ? ORDER BY id DESC LIMIT 1", (file_path, task_id))
        else:
            cursor.execute("SELECT * FROM files WHERE file_path = ? ORDER BY id DESC LIMIT 1", (file_path,))
        row = cursor.fetchone()
        return dict(row) if row else None

def get_all_task_aliases() -> List[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT alias, COALESCE(NULLIF(MAX(task_name), ''), alias) AS name
            FROM (
                SELECT UPPER(TRIM(alias)) AS alias, TRIM(name) AS task_name
                FROM sync_tasks
                WHERE alias IS NOT NULL AND TRIM(alias) != ''
                UNION ALL
                SELECT UPPER(TRIM(task_alias)) AS alias, '' AS task_name
                FROM files
                WHERE task_alias IS NOT NULL AND TRIM(task_alias) != ''
            )
            GROUP BY alias
            ORDER BY alias ASC
        """)
        return [dict(r) for r in cursor.fetchall()]

def set_file_transferring(file_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE files 
            SET status = 'transferring', 
                progress_pct = 0.0,
                last_attempt_at = CURRENT_TIMESTAMP, 
                attempts = attempts + 1
            WHERE id = ?
        """, (file_id,))

def set_file_completed(file_id: int):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE files 
            SET status = 'completed', 
                progress_pct = 100.0,
                error_message = NULL, 
                completed_at = CURRENT_TIMESTAMP
            WHERE id = ?
        """, (file_id,))

def set_file_error(file_id: int, error_message: str):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE files 
            SET status = 'error', 
                error_message = ?
            WHERE id = ?
        """, (error_message, file_id))

def retry_file(file_id: int) -> bool:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE files 
            SET status = 'pending', progress_pct = 0.0, error_message = NULL 
            WHERE id = ?
        """, (file_id,))
        return cursor.rowcount > 0

def retry_all_errors() -> int:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE files 
            SET status = 'pending', progress_pct = 0.0, error_message = NULL 
            WHERE status = 'error'
        """)
        return cursor.rowcount

def get_files_paginated(
    page: int = 1, 
    per_page: int = 20, 
    status: Optional[str] = None, 
    search: Optional[str] = None,
    task_alias: Optional[str] = None
) -> Dict[str, Any]:
    offset = (page - 1) * per_page
    where_clauses = []
    params = []
    
    if status and status != "all":
        where_clauses.append("status = ?")
        params.append(status)
        
    if task_alias and task_alias != "all":
        where_clauses.append("task_alias = ?")
        params.append(task_alias.strip().upper())

    if search:
        where_clauses.append("(file_path LIKE ? OR file_name LIKE ? OR error_message LIKE ? OR task_alias LIKE ?)")
        search_pattern = f"%{search}%"
        params.extend([search_pattern, search_pattern, search_pattern, search_pattern])
        
    where_sql = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Count total
        count_sql = f"SELECT COUNT(*) as total FROM files {where_sql}"
        cursor.execute(count_sql, params)
        total = cursor.fetchone()["total"]
        
        # Select items
        if status and status != "all":
            order_by = "ORDER BY id DESC"
        else:
            order_by = """ORDER BY 
                (CASE status 
                    WHEN 'transferring' THEN 1 
                    WHEN 'error' THEN 2 
                    WHEN 'pending' THEN 3 
                    ELSE 4 
                END), 
                id DESC"""

        select_sql = f"""
            SELECT * FROM files 
            {where_sql} 
            {order_by}
            LIMIT ? OFFSET ?
        """
        cursor.execute(select_sql, params + [per_page, offset])
        rows = cursor.fetchall()
        
        items = [dict(row) for row in rows]
        total_pages = (total + per_page - 1) // per_page if total > 0 else 1
        
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "total_pages": total_pages
        }

def get_stats() -> Dict[str, Any]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT 
                COUNT(*) as total,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed,
                SUM(CASE WHEN status = 'transferring' THEN 1 ELSE 0 END) as transferring,
                SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) as error,
                SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) as pending,
                SUM(file_size) as total_size,
                SUM(CASE WHEN status = 'completed' THEN file_size ELSE 0 END) as completed_size
            FROM files
        """)
        row = cursor.fetchone()
        
        # Check active tasks in sync_tasks
        cursor.execute("""
            SELECT 
                COUNT(*) as total_tasks,
                SUM(CASE WHEN state = 'running' THEN 1 ELSE 0 END) as running_tasks,
                SUM(CASE WHEN state = 'paused' THEN 1 ELSE 0 END) as paused_tasks,
                SUM(CASE WHEN is_syncing = 1 THEN 1 ELSE 0 END) as syncing_tasks
            FROM sync_tasks
        """)
        tasks_summary = cursor.fetchone()

        cursor.execute("SELECT current_file FROM sync_tasks WHERE is_syncing = 1 AND current_file IS NOT NULL LIMIT 1")
        active_file_row = cursor.fetchone()
        active_current_file = active_file_row["current_file"] if active_file_row else None

        if tasks_summary and (tasks_summary["total_tasks"] or 0) > 0:
            if tasks_summary["running_tasks"] > 0:
                overall_state = "running"
            elif tasks_summary["paused_tasks"] > 0:
                overall_state = "paused"
            else:
                overall_state = "stopped"
            is_syncing = bool(tasks_summary["syncing_tasks"] > 0)
            current_file = active_current_file
        else:
            # Fallback to legacy task_state
            cursor.execute("SELECT * FROM task_state WHERE id = 1")
            task_row = cursor.fetchone()
            overall_state = task_row["state"] if task_row else "stopped"
            is_syncing = bool(task_row["is_syncing"]) if task_row else False
            current_file = task_row["current_file"] if task_row else None

        cursor.execute("SELECT last_run, next_run FROM sync_tasks ORDER BY updated_at DESC LIMIT 1")
        time_row = cursor.fetchone()
        
        return {
            "total_files": row["total"] or 0,
            "completed": row["completed"] or 0,
            "transferring": row["transferring"] or 0,
            "error": row["error"] or 0,
            "pending": row["pending"] or 0,
            "total_size": row["total_size"] or 0,
            "completed_size": row["completed_size"] or 0,
            "task_state": overall_state,
            "is_syncing": is_syncing,
            "current_file": current_file,
            "last_run": time_row["last_run"] if time_row else None,
            "next_run": time_row["next_run"] if time_row else None
        }

# --- Task State Operations ---
def get_task_state() -> Dict[str, Any]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM task_state WHERE id = 1")
        row = cursor.fetchone()
        if row:
            return dict(row)
        return {"state": "stopped", "is_syncing": 0, "current_file": None}

def set_task_state(state: str, is_syncing: Optional[bool] = None, current_file: Optional[str] = None):
    with get_db() as conn:
        cursor = conn.cursor()
        updates = ["state = ?", "updated_at = CURRENT_TIMESTAMP"]
        params = [state]
        
        if is_syncing is not None:
            updates.append("is_syncing = ?")
            params.append(1 if is_syncing else 0)
            
        if current_file is not None or is_syncing is False:
            updates.append("current_file = ?")
            params.append(current_file if is_syncing else None)
            
        params.append(1)
        sql = f"UPDATE task_state SET {', '.join(updates)} WHERE id = ?"
        cursor.execute(sql, params)

def update_task_schedule_times(last_run: Optional[str] = None, next_run: Optional[str] = None):
    with get_db() as conn:
        cursor = conn.cursor()
        updates = []
        params = []
        if last_run:
            updates.append("last_run = ?")
            params.append(last_run)
        if next_run:
            updates.append("next_run = ?")
            params.append(next_run)
            
        if updates:
            params.append(1)
            cursor.execute(f"UPDATE task_state SET {', '.join(updates)} WHERE id = ?", params)

# --- History and System Logs ---
def start_sync_history_record() -> int:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO sync_history (started_at, status, files_discovered, files_transferred, files_failed, message)
            VALUES (CURRENT_TIMESTAMP, 'running', 0, 0, 0, 'Sincronización en curso...')
        """)
        return cursor.lastrowid

def finish_sync_history_record(
    history_id: int, 
    status: str, 
    discovered: int, 
    transferred: int, 
    failed: int, 
    message: str
):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE sync_history 
            SET finished_at = CURRENT_TIMESTAMP, 
                status = ?, 
                files_discovered = ?, 
                files_transferred = ?, 
                files_failed = ?, 
                message = ?
            WHERE id = ?
        """, (status, discovered, transferred, failed, message, history_id))

def get_sync_history(limit: int = 15) -> List[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM sync_history ORDER BY id DESC LIMIT ?
        """, (limit,))
        return [dict(row) for row in cursor.fetchall()]

def add_log(level: str, message: str, details: Optional[str] = None):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO system_logs (level, message, details)
            VALUES (?, ?, ?)
        """, (level, message, details))

def get_logs(limit: int = 50) -> List[Dict[str, Any]]:
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM system_logs ORDER BY id DESC LIMIT ?
        """, (limit,))
        return [dict(row) for row in cursor.fetchall()]

# --- Earthquake / Event List Parsing & File Matching ---
def parse_event_datetime(text: str) -> Optional[datetime]:
    """
    Parses a single earthquake timestamp (date + hour + minute, optional seconds)
    into a UTC-tagged nominal datetime matching extract_datetime_from_filename().
    Supports:
      - YYYY-MM-DD HH:MM[:SS]
      - YYYY-MM-DDTHH:MM[:SS][±HH:MM|Z]
      - YYYY/MM/DD HH:MM[:SS]
      - DD/MM/YYYY HH:MM[:SS]
      - DD-MM-YYYY HH:MM[:SS]
    """
    s = str(text or "").strip()
    if not s:
        return None

    # 1. Year-first: YYYY-MM-DD or YYYY/MM/DD followed by HH:MM(:SS)?
    m = re.search(r'\b(20\d{2})[-/](0?[1-9]|1[0-2])[-/](0?[1-9]|[12]\d|3[01])[T\s]+([01]?\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?', s)
    if m:
        y, mo, d, h, mi = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4)), int(m.group(5))
        sec = int(m.group(6)) if m.group(6) else 0
        try:
            return datetime(y, mo, d, h, mi, sec, tzinfo=timezone.utc)
        except ValueError:
            return None

    # 2. Day-first (ES/LatAm format): DD/MM/YYYY or DD-MM-YYYY followed by HH:MM(:SS)?
    m = re.search(r'\b(0?[1-9]|[12]\d|3[01])[-/](0?[1-9]|1[0-2])[-/](20\d{2})[T\s]+([01]?\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?', s)
    if m:
        d, mo, y, h, mi = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4)), int(m.group(5))
        sec = int(m.group(6)) if m.group(6) else 0
        try:
            return datetime(y, mo, d, h, mi, sec, tzinfo=timezone.utc)
        except ValueError:
            return None

    # 3. Compact ISO: YYYYMMDDTHHMM(SS)?
    m = re.search(r'\b(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])T([01]\d|2[0-3])([0-5]\d)([0-5]\d)?\b', s)
    if m:
        y, mo, d, h, mi = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4)), int(m.group(5))
        sec = int(m.group(6)) if m.group(6) else 0
        try:
            return datetime(y, mo, d, h, mi, sec, tzinfo=timezone.utc)
        except ValueError:
            return None

    return None

def parse_event_list(raw_text: str) -> Tuple[List[Dict[str, Any]], List[str]]:
    """
    Parses a multi-line earthquake/event list.
    Blank lines and lines starting with '#' are ignored.
    Optional labels separated by ',', ';', '|' or tab are preserved.
    Returns (events, invalid_lines).
    """
    events: List[Dict[str, Any]] = []
    invalid: List[str] = []
    if not raw_text:
        return events, invalid

    for line_no, raw_line in enumerate(str(raw_text).splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue

        dt = parse_event_datetime(line)
        if not dt:
            # Skip common CSV header rows before any valid event has been parsed
            low = line.lower()
            if not events and any(k in low for k in ("fecha", "date", "timestamp", "hora", "time")):
                continue
            invalid.append(line)
            continue

        # Extract optional label from CSV/delimited parts
        label = ""
        parts = [p.strip() for p in re.split(r'[,;|\t]+', line) if p.strip()]
        if len(parts) > 1:
            non_dt_parts = [p for p in parts if not parse_event_datetime(p)]
            # Avoid keeping a standalone time column if date and time were split across columns
            filtered_labels = [p for p in non_dt_parts if not re.fullmatch(r'\d{1,2}:\d{2}(:\d{2})?', p)]
            label = " ".join(filtered_labels).strip()

        events.append({
            "index": len(events) + 1,
            "raw": line,
            "label": label or f"Sismo #{len(events) + 1}",
            "datetime": dt,
            "timestamp": dt.strftime("%Y-%m-%d %H:%M:%S"),
        })

    return events, invalid

def match_files_for_events(
    events: List[Dict[str, Any]],
    files_before: int = 2,
    files_after: int = 2,
    task_id: Optional[int] = None,
    skip_completed: bool = False,
    max_gap_minutes: int = 60,
    candidate_files_by_task: Optional[Dict[int, List[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """
    Finds the surrounding files around each earthquake timestamp using the
    timestamp encoded in each filename (falling back to mod_time).

    For each event and each task timeline:
      - Locates the closest file to the event timestamp.
      - Respects max_gap_minutes (0 = unlimited) so unrelated distant files are never grabbed.
      - Collects `files_before` files before + the closest file + `files_after` files after.
    Returns matched events breakdown, deduplicated unique files list, IDs, and totals.
    """
    n_before = max(0, int(files_before or 0))
    n_after = max(0, int(files_after or 0))
    max_gap_sec = max(0, int(max_gap_minutes or 0)) * 60

    # Build per-task sorted timelines: { task_id: [(file_dt, file_dict), ...] }
    timelines: Dict[int, List[Tuple[datetime, Dict[str, Any]]]] = {}
    task_names: Dict[int, str] = {}

    if candidate_files_by_task is not None:
        for t_id, f_list in candidate_files_by_task.items():
            entries = []
            for f in f_list:
                fname = f.get("file_name") or f.get("Name") or f.get("file_path") or f.get("Path") or ""
                mod_t = f.get("mod_time") or f.get("ModTime") or ""
                dt = extract_datetime_from_filename(fname, mod_t)
                if dt:
                    entries.append((dt, f))
                    if not task_names.get(t_id):
                        task_names[t_id] = f.get("task_alias") or f"#{t_id}"
            entries.sort(key=lambda pair: pair[0])
            if entries:
                timelines[t_id] = entries
    else:
        with get_db() as conn:
            cursor = conn.cursor()
            if task_id is not None:
                cursor.execute(
                    "SELECT id, task_id, task_alias, file_path, file_name, file_size, mod_time, status FROM files WHERE task_id = ?",
                    (int(task_id),)
                )
            else:
                cursor.execute(
                    "SELECT id, task_id, task_alias, file_path, file_name, file_size, mod_time, status FROM files"
                )
            rows = cursor.fetchall()
            for r in rows:
                d = dict(r)
                t_id = d["task_id"] if d["task_id"] is not None else 0
                dt = extract_datetime_from_filename(d.get("file_name") or d.get("file_path"), d.get("mod_time"))
                if dt:
                    timelines.setdefault(t_id, []).append((dt, d))
                    if d.get("task_alias") and not task_names.get(t_id):
                        task_names[t_id] = d["task_alias"]
        for t_id in timelines:
            timelines[t_id].sort(key=lambda pair: pair[0])

    import bisect

    event_results: List[Dict[str, Any]] = []
    unique_files_map: Dict[Any, Dict[str, Any]] = {}
    skipped_completed = 0
    unmatched_events = 0

    for ev in events:
        ev_dt: datetime = ev["datetime"]
        ev_matched: List[Dict[str, Any]] = []

        for t_id, entries in timelines.items():
            dts = [p[0] for p in entries]
            pos = bisect.bisect_left(dts, ev_dt)
            candidates = []
            if pos < len(entries):
                candidates.append(pos)
            if pos > 0:
                candidates.append(pos - 1)
            if not candidates:
                continue

            pivot_idx = min(candidates, key=lambda idx: abs((entries[idx][0] - ev_dt).total_seconds()))
            pivot_gap = abs((entries[pivot_idx][0] - ev_dt).total_seconds())
            if max_gap_sec > 0 and pivot_gap > max_gap_sec:
                continue

            start_idx = max(0, pivot_idx - n_before)
            end_idx = min(len(entries), pivot_idx + n_after + 1)

            for idx in range(start_idx, end_idx):
                f_dt, f_dict = entries[idx]
                status = f_dict.get("status", "pending")
                if skip_completed and status == "completed":
                    skipped_completed += 1
                    continue
                delta_sec = int((f_dt - ev_dt).total_seconds())
                entry = {
                    "id": f_dict.get("id"),
                    "task_id": f_dict.get("task_id", t_id),
                    "task_alias": f_dict.get("task_alias") or task_names.get(t_id, ""),
                    "file_path": f_dict.get("file_path") or f_dict.get("Path") or "",
                    "file_name": f_dict.get("file_name") or f_dict.get("Name") or "",
                    "file_size": f_dict.get("file_size") if f_dict.get("file_size") is not None else f_dict.get("Size", 0),
                    "mod_time": f_dict.get("mod_time") or f_dict.get("ModTime") or "",
                    "status": status,
                    "file_timestamp": f_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "delta_seconds": delta_sec,
                    "is_closest": (idx == pivot_idx),
                }
                ev_matched.append(entry)
                unique_key = entry["id"] if entry["id"] is not None else f"{entry['task_id']}::{entry['file_path']}"
                if unique_key not in unique_files_map:
                    unique_files_map[unique_key] = entry

        if not ev_matched:
            unmatched_events += 1

        event_results.append({
            "index": ev["index"],
            "label": ev["label"],
            "raw": ev["raw"],
            "timestamp": ev["timestamp"],
            "matched_count": len(ev_matched),
            "files": ev_matched,
        })

    unique_files = list(unique_files_map.values())
    unique_files.sort(key=lambda x: (x.get("file_timestamp", ""), x.get("task_alias", "")))
    unique_ids = [f["id"] for f in unique_files if f.get("id") is not None]
    total_size = sum(int(f.get("file_size") or 0) for f in unique_files)

    return {
        "events": event_results,
        "unique_files": unique_files,
        "unique_file_ids": unique_ids,
        "unique_count": len(unique_files),
        "total_size": total_size,
        "skipped_completed_count": skipped_completed,
        "unmatched_events_count": unmatched_events,
    }
