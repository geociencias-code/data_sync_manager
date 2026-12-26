import os
import sys
import json
import asyncio
import platform
import subprocess
import logging
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, Any, List, Tuple

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

from app import database
from app.config import TEMPLATES_DIR, BASE_DIR, get_lan_ip, get_tailscale_ip, get_all_network_interfaces
from app.rclone_manager import RcloneManager
from app.sync_engine import sync_engine
from app.websocket_manager import ws_manager

logger = logging.getLogger("sync_app.routes")
router = APIRouter()

# --- Request Models ---
class SettingsPayload(BaseModel):
    # SFTP Source
    source_type: str = "sftp"
    source_host: str = ""
    source_port: str = "22"
    source_user: str = ""
    source_pass: Optional[str] = None
    source_key_file: Optional[str] = ""
    source_path: Optional[str] = ""
    
    # Destination
    dest_type: str = "s3"  # "s3" or "ftp"
    
    # S3 Dest
    s3_provider: str = "AWS"
    s3_bucket: Optional[str] = ""
    s3_access_key: Optional[str] = ""
    s3_secret_key: Optional[str] = None
    s3_region: str = "us-east-1"
    s3_endpoint: Optional[str] = ""
    s3_path: Optional[str] = ""
    
    # FTP Dest
    ftp_host: Optional[str] = ""
    ftp_port: str = "21"
    ftp_user: Optional[str] = ""
    ftp_pass: Optional[str] = None
    ftp_path: Optional[str] = ""
    
    # Scheduler
    sync_interval: str = "60"
    auto_start: str = "1"
    recursive_scan: str = "1"
    delete_source_after: str = "0"
    max_retries: str = "3"
    date_from: Optional[str] = ""
    date_to: Optional[str] = ""
    organize_by_date: str = "1"
    max_files_per_cycle: str = "0"
    max_concurrent_transfers: str = "1"

class TestConnectionPayload(BaseModel):
    settings: Dict[str, Any]

class TaskPayload(BaseModel):
    id: Optional[int] = None
    name: Optional[str] = ""
    alias: str
    description: Optional[str] = ""
    source_profile_id: Optional[int] = None
    dest_profile_id: Optional[int] = None
    source_type: str = "sftp"
    source_host: str = ""
    source_port: str = "22"
    source_user: str = ""
    source_pass: Optional[str] = None
    source_key_file: Optional[str] = ""
    source_path: Optional[str] = ""
    dest_type: str = "s3"
    s3_provider: str = "AWS"
    s3_bucket: Optional[str] = ""
    s3_access_key: Optional[str] = ""
    s3_secret_key: Optional[str] = None
    s3_region: str = "us-east-1"
    s3_endpoint: Optional[str] = ""
    s3_path: Optional[str] = ""
    ftp_host: Optional[str] = ""
    ftp_port: str = "21"
    ftp_user: Optional[str] = ""
    ftp_pass: Optional[str] = None
    ftp_path: Optional[str] = ""
    date_from: Optional[str] = ""
    date_to: Optional[str] = ""
    sync_interval: int = 60
    min_file_age: int = 2
    recursive_scan: int = 1
    auto_start: int = 1
    organize_by_date: int = 1
    max_files_per_cycle: int = 0
    max_concurrent_transfers: int = 1

class ConnectionProfilePayload(BaseModel):
    id: Optional[int] = None
    name: str
    role: str = "source"        # 'source' or 'destination'
    conn_type: str = "sftp"     # 'sftp', 's3', 'ftp'
    host: Optional[str] = ""
    port: Optional[str] = ""
    username: Optional[str] = ""
    password: Optional[str] = None
    key_file: Optional[str] = ""
    base_path: Optional[str] = ""
    s3_provider: Optional[str] = "Other"
    s3_access_key: Optional[str] = ""
    s3_secret_key: Optional[str] = None
    s3_region: Optional[str] = "us-east-1"
    s3_endpoint: Optional[str] = ""
    s3_bucket: Optional[str] = ""

class EventMatchPayload(BaseModel):
    events_text: str
    files_before: int = 2
    files_after: int = 2
    task_id: Optional[int] = None
    search_mode: str = "db"     # 'db' or 'nas'
    skip_completed: bool = False
    max_gap_minutes: int = 60

class EventUploadPayload(BaseModel):
    file_ids: List[int]
    background: bool = True

class TransferSelectedPayload(BaseModel):
    file_ids: List[int]

def _mask_profile(p: Dict[str, Any]) -> Dict[str, Any]:
    masked = dict(p)
    masked["has_password"] = bool(p.get("password"))
    masked["has_s3_secret"] = bool(p.get("s3_secret_key"))
    masked["password"] = "********" if p.get("password") else ""
    masked["s3_secret_key"] = "********" if p.get("s3_secret_key") else ""
    return masked

def _profile_to_settings(p: Dict[str, Any]) -> Dict[str, Any]:
    role = (p.get("role") or "source").lower()
    ctype = (p.get("conn_type") or ("sftp" if role == "source" else "s3")).lower()
    if role == "source" or ctype == "sftp":
        return {
            "source_type": "sftp",
            "source_host": p.get("host") or "",
            "source_port": p.get("port") or "22",
            "source_user": p.get("username") or "",
            "source_pass": p.get("password") or "",
            "source_key_file": p.get("key_file") or "",
            "source_path": p.get("base_path") or "",
        }
    if ctype == "s3":
        return {
            "dest_type": "s3",
            "s3_provider": p.get("s3_provider") or "Other",
            "s3_access_key": p.get("s3_access_key") or "",
            "s3_secret_key": p.get("s3_secret_key") or "",
            "s3_region": p.get("s3_region") or "us-east-1",
            "s3_endpoint": p.get("s3_endpoint") or "",
            "s3_bucket": p.get("s3_bucket") or "",
            "s3_path": p.get("base_path") or "",
        }
    return {
        "dest_type": "ftp",
        "ftp_host": p.get("host") or "",
        "ftp_port": p.get("port") or "21",
        "ftp_user": p.get("username") or "",
        "ftp_pass": p.get("password") or "",
        "ftp_path": p.get("base_path") or "",
    }

# --- Frontend Root ---
@router.get("/", response_class=HTMLResponse)
async def serve_index():
    index_file = TEMPLATES_DIR / "index.html"
    if not index_file.exists():
        raise HTTPException(status_code=404, detail="Template index.html no encontrado.")
    return HTMLResponse(content=index_file.read_text(encoding="utf-8"))

def get_current_system_status() -> Dict[str, Any]:
    stats = database.get_stats()
    # Ensure current in-memory engine state is reflected
    engine_state = sync_engine.state
    if engine_state:
        stats["task_state"] = engine_state

    is_syncing = bool(sync_engine.is_syncing or stats.get("is_syncing", False) or (stats.get("transferring", 0) > 0))
    current_file = sync_engine.current_file_path or stats.get("current_file")

    current_progress = None
    for runner in sync_engine.runners.values():
        if runner.current_file_progress:
            current_progress = runner.current_file_progress
            break

    stats["is_syncing"] = is_syncing
    stats["current_file"] = current_file
    stats["current_file_progress"] = current_progress
    
    port = int(os.getenv("PORT", 8000))
    lan_ip = get_lan_ip()
    ts_ip = get_tailscale_ip()
    interfaces = get_all_network_interfaces()
    stats["lan_ip"] = lan_ip
    stats["tailscale_ip"] = ts_ip
    stats["port"] = port
    stats["local_url"] = f"http://localhost:{port}"
    stats["network_url"] = f"http://{lan_ip}:{port}" if lan_ip != "127.0.0.1" else f"http://localhost:{port}"
    stats["tailscale_url"] = f"http://{ts_ip}:{port}" if ts_ip else None
    stats["network_interfaces"] = interfaces
    return stats

# --- Status & Control Endpoints ---
@router.get("/api/status")
async def get_status():
    return get_current_system_status()

@router.get("/api/network-interfaces")
async def get_network_ips():
    return {"interfaces": get_all_network_interfaces()}

@router.post("/api/control/{action}")
async def control_task(action: str):
    valid_actions = ["start", "pause", "resume", "stop", "sync_now"]
    if action not in valid_actions:
        raise HTTPException(status_code=400, detail=f"Acción inválida '{action}'. Válidas: {valid_actions}")
        
    if action == "start":
        sync_engine.start()
    elif action == "pause":
        sync_engine.pause()
    elif action == "resume":
        sync_engine.resume()
    elif action == "stop":
        sync_engine.stop()
    elif action == "sync_now":
        sync_engine.sync_now()
        
    return {
        "status": "success",
        "action": action,
        "current_state": sync_engine.state,
        "is_syncing": sync_engine.is_syncing
    }

# --- Reusable Connection Profiles Endpoints ---
@router.get("/api/profiles")
async def list_profiles(role: Optional[str] = Query(None)):
    profiles = database.get_all_profiles(role=role)
    return {"profiles": [_mask_profile(p) for p in profiles]}

@router.get("/api/profiles/{profile_id}")
async def get_profile(profile_id: int):
    profile = database.get_profile_by_id(profile_id)
    if not profile:
        raise HTTPException(status_code=404, detail="Perfil de conexión no encontrado.")
    return _mask_profile(profile)

@router.post("/api/profiles")
async def create_profile_endpoint(payload: ConnectionProfilePayload):
    clean_name = (payload.name or "").strip()
    if not clean_name:
        raise HTTPException(status_code=400, detail="El nombre del perfil es obligatorio.")
    role = (payload.role or "source").strip().lower()
    if role not in ("source", "destination"):
        raise HTTPException(status_code=400, detail="Rol inválido. Use 'source' o 'destination'.")
    conn_type = (payload.conn_type or ("sftp" if role == "source" else "s3")).strip().lower()
    if conn_type not in ("sftp", "s3", "ftp"):
        raise HTTPException(status_code=400, detail="Tipo de conexión inválido. Use 'sftp', 's3' o 'ftp'.")
    existing = database.get_profile_by_name(clean_name)
    if existing:
        raise HTTPException(status_code=400, detail=f"Ya existe un perfil con el nombre '{clean_name}'.")
    try:
        data = payload.model_dump()
        data["name"] = clean_name
        data["role"] = role
        data["conn_type"] = conn_type
        pid = database.create_profile(data)
        database.add_log("INFO", f"Perfil general de {'origen' if role == 'source' else 'destino'} creado: {clean_name} ({conn_type.upper()})")
        return {"status": "success", "profile_id": pid, "profile": _mask_profile(database.get_profile_by_id(pid)), "message": f"Perfil '{clean_name}' guardado con éxito."}
    except Exception as e:
        logger.exception(f"Error creando perfil '{clean_name}': {e}")
        raise HTTPException(status_code=500, detail=f"Error interno al crear perfil: {e}")

@router.put("/api/profiles/{profile_id}")
async def update_profile_endpoint(profile_id: int, payload: ConnectionProfilePayload):
    existing = database.get_profile_by_id(profile_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Perfil de conexión no encontrado.")
    clean_name = (payload.name or "").strip()
    if not clean_name:
        raise HTTPException(status_code=400, detail="El nombre del perfil es obligatorio.")
    dup = database.get_profile_by_name(clean_name)
    if dup and dup["id"] != profile_id:
        raise HTTPException(status_code=400, detail=f"Ya existe otro perfil con el nombre '{clean_name}'.")
    try:
        data = payload.model_dump()
        data["name"] = clean_name
        if data.get("password") in ("********", "", None):
            data.pop("password", None)
        if data.get("s3_secret_key") in ("********", "", None):
            data.pop("s3_secret_key", None)
        database.update_profile(profile_id, data)
        sync_engine.regenerate_configs_for_profile(profile_id)
        updated = database.get_profile_by_id(profile_id)
        database.add_log("INFO", f"Perfil general actualizado: {clean_name}. Tareas vinculadas sincronizadas.")
        return {"status": "success", "profile": _mask_profile(updated), "message": f"Perfil '{clean_name}' actualizado correctamente."}
    except Exception as e:
        logger.exception(f"Error actualizando perfil {profile_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error interno al actualizar perfil: {e}")

@router.delete("/api/profiles/{profile_id}")
async def delete_profile_endpoint(profile_id: int):
    existing = database.get_profile_by_id(profile_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Perfil de conexión no encontrado.")
    linked = database.get_tasks_using_profile(profile_id)
    if linked:
        aliases = ", ".join(t["alias"] for t in linked)
        raise HTTPException(
            status_code=400,
            detail=f"No se puede eliminar '{existing['name']}' porque lo usan {len(linked)} tarea(s): {aliases}. Desvincúlalo primero."
        )
    database.delete_profile(profile_id)
    database.add_log("INFO", f"Perfil general eliminado: {existing['name']}")
    return {"status": "success", "message": f"Perfil '{existing['name']}' eliminado."}

@router.post("/api/profiles/{profile_id}/ping")
async def ping_profile_endpoint(profile_id: int):
    profile = database.get_profile_by_id(profile_id)
    if not profile:
        raise HTTPException(status_code=404, detail="Perfil de conexión no encontrado.")
    settings = _profile_to_settings(profile)
    target = "source" if profile.get("role") == "source" else "destination"
    result = await asyncio.to_thread(RcloneManager.ping_endpoints, settings, target=target)
    result["profile_name"] = profile.get("name")
    return result

@router.post("/api/profiles/test")
async def test_profile_endpoint(payload: ConnectionProfilePayload):
    data = payload.model_dump()
    if data.get("id"):
        existing = database.get_profile_by_id(int(data["id"]))
        if existing:
            if not data.get("password") or data.get("password") == "********":
                data["password"] = existing.get("password") or ""
            if not data.get("s3_secret_key") or data.get("s3_secret_key") == "********":
                data["s3_secret_key"] = existing.get("s3_secret_key") or ""
    settings = _profile_to_settings(data)
    if (data.get("role") or "source").lower() == "source":
        ok, msg = await asyncio.to_thread(RcloneManager.test_source_connection, settings)
    else:
        ok, msg = await asyncio.to_thread(RcloneManager.test_dest_connection, settings)
    return {"success": ok, "message": msg}

# --- Multi-Task Management Endpoints ---
@router.get("/api/tasks")
async def list_tasks():
    tasks = database.get_all_tasks()
    for t in tasks:
        t_id = t["id"]
        runner = sync_engine.runners.get(t_id)
        if runner:
            t["live_state"] = runner.state
            t["is_syncing"] = runner.is_syncing
            t["current_file"] = runner.current_file_path
        else:
            t["live_state"] = t.get("state", "stopped")
            t["is_syncing"] = False
            t["current_file"] = None
    return {"tasks": tasks}

@router.post("/api/tasks")
async def create_task(payload: TaskPayload):
    existing = database.get_task_by_alias(payload.alias)
    if existing:
        raise HTTPException(status_code=400, detail=f"Ya existe una tarea con el alias '{payload.alias}'.")
    try:
        task_data = payload.model_dump()
        if not (task_data.get("name") or "").strip():
            task_data["name"] = task_data["alias"].strip().upper()
        task_id = database.create_task(task_data)
        runner = sync_engine.get_or_create_runner(task_id)
        if payload.auto_start == 1:
            runner.start()
        return {"status": "success", "task_id": task_id, "message": f"Tarea '{task_data['name']}' creada con éxito."}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Error creando tarea '{payload.alias}': {e}")
        raise HTTPException(status_code=500, detail=f"Error interno al crear la tarea: {e}")

@router.get("/api/tasks/{task_id}")
async def get_task(task_id: int):
    task = database.get_task_by_id(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Tarea no encontrada.")
    masked = dict(task)
    masked["has_source_pass"] = bool(task.get("source_pass"))
    masked["has_s3_secret"] = bool(task.get("s3_secret_key"))
    masked["has_ftp_pass"] = bool(task.get("ftp_pass"))
    masked["source_pass"] = "********" if task.get("source_pass") else ""
    masked["s3_secret_key"] = "********" if task.get("s3_secret_key") else ""
    masked["ftp_pass"] = "********" if task.get("ftp_pass") else ""
    return masked

@router.put("/api/tasks/{task_id}")
async def update_task_endpoint(task_id: int, payload: TaskPayload):
    task = database.get_task_by_id(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Tarea no encontrada.")
    
    data = payload.model_dump()
    data.pop("id", None)
    if not (data.get("name") or "").strip():
        data["name"] = (data.get("alias") or task.get("alias") or "").strip().upper()
    if data.get("source_pass") in ("********", "", None):
        del data["source_pass"]
    if data.get("s3_secret_key") in ("********", "", None):
        del data["s3_secret_key"]
    if data.get("ftp_pass") in ("********", "", None):
        del data["ftp_pass"]
        
    try:
        database.update_task(task_id, data)
    except Exception as e:
        logger.exception(f"Error actualizando tarea {task_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error interno al actualizar la tarea: {e}")

    # Regenerate task runner configuration if runner exists
    runner = sync_engine.runners.get(task_id)
    updated_task = database.get_task_by_id(task_id)
    if runner and updated_task:
        try:
            RcloneManager.generate_config_file(updated_task, target_path=runner.conf_path)
        except Exception as e:
            logger.warning(f"Error regenerando configuración rclone para tarea {task_id}: {e}")

    return {"status": "success", "message": "Tarea actualizada correctamente."}

@router.delete("/api/tasks/{task_id}")
async def delete_task_endpoint(task_id: int):
    sync_engine.remove_runner(task_id)
    database.delete_task(task_id)
    return {"status": "success", "message": "Tarea y sus registros eliminados."}

@router.post("/api/tasks/{task_id}/control/{action}")
async def control_single_task(task_id: int, action: str):
    valid_actions = ["start", "pause", "resume", "stop", "sync_now"]
    if action not in valid_actions:
        raise HTTPException(status_code=400, detail=f"Acción inválida '{action}'. Válidas: {valid_actions}")
        
    task = database.get_task_by_id(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Tarea no encontrada.")
        
    if action == "start":
        sync_engine.start_task(task_id)
    elif action == "pause":
        sync_engine.pause_task(task_id)
    elif action == "resume":
        sync_engine.resume_task(task_id)
    elif action == "stop":
        sync_engine.stop_task(task_id)
    elif action == "sync_now":
        sync_engine.sync_task_now(task_id)
        
    runner = sync_engine.get_or_create_runner(task_id)
    return {
        "status": "success",
        "task_id": task_id,
        "action": action,
        "state": runner.state,
        "is_syncing": runner.is_syncing
    }

@router.post("/api/tasks/scan-preview")
async def scan_preview_task(payload: TestConnectionPayload):
    """
    On-demand remote scan to preview files available in the SFTP source folder
    before or during task configuration, applying optional date filters.
    """
    settings = dict(payload.settings)
    task_id = settings.get("id")
    task_alias = settings.get("alias")
    
    existing_task = None
    if task_id:
        try:
            existing_task = database.get_task_by_id(int(task_id))
        except (ValueError, TypeError):
            pass
    if not existing_task and task_alias:
        existing_task = database.get_task_by_alias(str(task_alias))
        
    if existing_task:
        for secret_field in ("source_pass", "s3_secret_key", "ftp_pass"):
            val = settings.get(secret_field)
            if not val or val == "********":
                real_val = existing_task.get(secret_field)
                if real_val:
                    settings[secret_field] = real_val

    if settings.get("source_profile_id") or settings.get("dest_profile_id"):
        settings = database.resolve_task_config(settings)

    recursive = str(settings.get("recursive_scan", "1")) in ("1", "true", "True", True, 1)
    success, files, err = await asyncio.to_thread(
        RcloneManager.scan_source_files,
        settings,
        recursive,
        3
    )
    if not success:
        return {"success": False, "message": err, "files": [], "count": 0, "total_size": 0}

    # Filter files by date range if specified in settings
    date_from = settings.get("date_from")
    date_to = settings.get("date_to")
    dt_from = database.parse_filter_datetime(date_from, is_end_of_day=False) if date_from else None
    dt_to = database.parse_filter_datetime(date_to, is_end_of_day=True) if date_to else None

    if dt_from is not None or dt_to is not None:
        filtered = []
        for f in files:
            fname = f.get("Name") or f.get("Path") or ""
            file_dt = database.extract_datetime_from_filename(fname, f.get("ModTime", ""))
            if file_dt is None and f.get("ModTime"):
                file_dt = database.parse_iso_datetime(f.get("ModTime", ""))
            if not file_dt:
                continue
            if dt_from is not None and file_dt < dt_from:
                continue
            if dt_to is not None and file_dt > dt_to:
                continue
            filtered.append(f)
        files = filtered

    total_size = sum(f.get("Size", 0) for f in files)
    filter_msg = ""
    if dt_from and dt_to:
        filter_msg = f" (Filtro: {date_from} hasta {date_to})"
    elif dt_from:
        filter_msg = f" (Filtro: desde {date_from})"
    elif dt_to:
        filter_msg = f" (Filtro: hasta {date_to})"

    return {
        "success": True, 
        "files": files[:150],
        "count": len(files),
        "total_size": total_size,
        "message": f"Se detectaron {len(files)} archivo(s) en la carpeta remota{filter_msg}."
    }

@router.get("/api/task-aliases")
async def list_task_aliases():
    return {"aliases": database.get_all_task_aliases()}

@router.post("/api/files/transfer-selected")
async def transfer_selected_files_endpoint(payload: TransferSelectedPayload):
    """Immediately transfers selected files from the UI table."""
    result = await sync_engine.transfer_selected_files(payload.file_ids)
    return result

# --- Earthquake / Event List Matching & Auto-Upload Endpoints ---
@router.post("/api/events/match")
async def match_earthquake_events(payload: EventMatchPayload):
    """
    Parses a list of earthquake timestamps (date + hour + minute) and locates
    the surrounding files (`files_before` before + closest + `files_after` after)
    using the timestamp encoded in each filename.
    Supports searching either local SQLite DB (instant) or live SFTP NAS scan.
    """
    events, invalid_lines = database.parse_event_list(payload.events_text)
    if not events:
        detail = "No se detectaron fechas/horas válidas en la lista de sismos."
        if invalid_lines:
            detail += f" Ejemplos no reconocidos: {', '.join(invalid_lines[:3])}"
        return {
            "success": False,
            "message": detail,
            "events": [],
            "unique_files": [],
            "unique_file_ids": [],
            "unique_count": 0,
            "total_size": 0,
            "invalid_lines": invalid_lines,
        }

    search_mode = (payload.search_mode or "db").strip().lower()
    scan_errors: List[str] = []

    if search_mode == "nas":
        target_tasks = []
        if payload.task_id:
            t = database.get_task_by_id(int(payload.task_id))
            if not t:
                raise HTTPException(status_code=404, detail="Tarea no encontrada.")
            target_tasks = [t]
        else:
            target_tasks = database.get_all_tasks()

        if not target_tasks:
            return {
                "success": False,
                "message": "No hay tareas configuradas para escanear en el NAS.",
                "events": [],
                "unique_files": [],
                "unique_file_ids": [],
                "unique_count": 0,
                "total_size": 0,
                "invalid_lines": invalid_lines,
            }

        candidate_by_task: Dict[int, List[Dict[str, Any]]] = {}
        for t in target_tasks:
            t_id = t["id"]
            t_alias = t.get("alias", "")
            ok, scanned_files, err = await asyncio.to_thread(
                RcloneManager.scan_source_files,
                t,
                bool(t.get("recursive_scan", 1)),
                None
            )
            if not ok:
                scan_errors.append(f"[{t_alias}] {err}")
                continue
            enriched = []
            for f in scanned_files:
                item = dict(f)
                item["task_id"] = t_id
                item["task_alias"] = t_alias
                item["file_path"] = f.get("Path") or ""
                item["file_name"] = f.get("Name") or ""
                item["file_size"] = f.get("Size", 0)
                item["mod_time"] = f.get("ModTime", "")
                enriched.append(item)
            candidate_by_task[t_id] = enriched

        if not candidate_by_task and scan_errors:
            return {
                "success": False,
                "message": "Error escaneando el NAS: " + " | ".join(scan_errors),
                "events": [],
                "unique_files": [],
                "unique_file_ids": [],
                "unique_count": 0,
                "total_size": 0,
                "invalid_lines": invalid_lines,
                "scan_errors": scan_errors,
            }

        match_res = await asyncio.to_thread(
            database.match_files_for_events,
            events,
            payload.files_before,
            payload.files_after,
            payload.task_id,
            False,
            payload.max_gap_minutes,
            candidate_by_task,
        )

        # Register ONLY the matched event files in SQLite (no date filter applied) so they have real IDs
        matched_by_task: Dict[int, List[Dict[str, Any]]] = {}
        for mf in match_res["unique_files"]:
            matched_by_task.setdefault(mf["task_id"], []).append({
                "Path": mf["file_path"],
                "Name": mf["file_name"],
                "Size": mf["file_size"],
                "ModTime": mf["mod_time"],
            })

        id_lookup: Dict[Tuple[int, str], Dict[str, Any]] = {}
        for t in target_tasks:
            t_id = t["id"]
            if t_id in matched_by_task:
                await asyncio.to_thread(
                    database.map_task_files,
                    t_id,
                    t.get("alias", ""),
                    matched_by_task[t_id],
                    min_age_seconds=0,
                    allow_overwrite=False,
                    date_from=None,
                    date_to=None,
                )
                for mf in matched_by_task[t_id]:
                    row = database.get_file_by_path(mf["Path"], task_id=t_id)
                    if row:
                        id_lookup[(t_id, mf["Path"])] = row

        # Attach DB ids and real statuses back to unique_files and events
        skipped_completed = 0
        final_unique = []
        for uf in match_res["unique_files"]:
            row = id_lookup.get((uf["task_id"], uf["file_path"]))
            if row:
                uf["id"] = row["id"]
                uf["status"] = row.get("status", "pending")
            if payload.skip_completed and uf["status"] == "completed":
                skipped_completed += 1
                continue
            final_unique.append(uf)

        for ev_r in match_res["events"]:
            kept = []
            for f in ev_r["files"]:
                row = id_lookup.get((f["task_id"], f["file_path"]))
                if row:
                    f["id"] = row["id"]
                    f["status"] = row.get("status", "pending")
                if payload.skip_completed and f["status"] == "completed":
                    continue
                kept.append(f)
            ev_r["files"] = kept
            ev_r["matched_count"] = len(kept)

        match_res["unique_files"] = final_unique
        match_res["unique_file_ids"] = [f["id"] for f in final_unique if f.get("id") is not None]
        match_res["unique_count"] = len(final_unique)
        match_res["total_size"] = sum(int(f.get("file_size") or 0) for f in final_unique)
        match_res["skipped_completed_count"] = skipped_completed
        match_res["unmatched_events_count"] = sum(1 for ev_r in match_res["events"] if ev_r["matched_count"] == 0)
    else:
        match_res = await asyncio.to_thread(
            database.match_files_for_events,
            events,
            payload.files_before,
            payload.files_after,
            payload.task_id,
            payload.skip_completed,
            payload.max_gap_minutes,
            None,
        )

    msg = f"Se detectaron {len(events)} sismo(s) y {match_res['unique_count']} archivo(s) único(s) alrededor de ellos."
    if match_res["unmatched_events_count"] > 0:
        msg += f" ({match_res['unmatched_events_count']} sin archivos cercanos.)"
    if scan_errors:
        msg += f" Avisos NAS: {' | '.join(scan_errors)}"

    return {
        "success": True,
        "message": msg,
        "invalid_lines": invalid_lines,
        "scan_errors": scan_errors,
        **match_res,
    }

@router.post("/api/events/upload")
async def upload_earthquake_event_files(payload: EventUploadPayload):
    """
    Immediately queues & uploads the matched earthquake event files,
    using the exact same transfer mechanism as manual 'Enviar Seleccionados Ahora'.
    """
    unique_ids = list(dict.fromkeys(int(fid) for fid in payload.file_ids if fid))
    if not unique_ids:
        raise HTTPException(status_code=400, detail="No hay archivos válidos para subir.")

    if not payload.background:
        result = await sync_engine.transfer_selected_files(unique_ids)
        return result

    database.add_log("INFO", f"[SISMOS] Iniciando subida automática de {len(unique_ids)} archivo(s) seleccionados por lista de sismos.")

    async def _run_bg_upload(ids: List[int]):
        try:
            res = await sync_engine.transfer_selected_files(ids)
            database.add_log(
                "INFO",
                f"[SISMOS] Subida finalizada: {res.get('transferred', 0)} exitoso(s), {res.get('failed', 0)} con error."
            )
            ws_manager.broadcast_sync("files_changed")
            sync_engine.broadcast_status()
        except Exception as e:
            logger.exception(f"Error en subida automática de lista de sismos: {e}")
            database.add_log("ERROR", f"[SISMOS] Error en subida automática: {e}")

    asyncio.create_task(_run_bg_upload(unique_ids))
    return {
        "success": True,
        "started": True,
        "total": len(unique_ids),
        "message": f"Subida automática iniciada en segundo plano para {len(unique_ids)} archivo(s). Sigue el progreso en vivo en la tabla o en el banner superior."
    }

@router.post("/api/tasks/scan-all")
async def scan_all_tasks_only_endpoint():
    """
    Triggers remote file scan across all tasks, discovering and mapping files
    into SQLite WITHOUT starting task runners or changing running state.
    """
    result = await sync_engine.scan_all_tasks()
    return result

@router.post("/api/tasks/scan-and-start")
async def scan_and_start_all_tasks():
    """
    Triggers remote file scan across all tasks, maps discovered files to SQLite,
    and starts the execution of all tasks.
    """
    result = await sync_engine.scan_all_and_start()
    return result

@router.post("/api/network/ping")
async def ping_network_endpoints(payload: Optional[TestConnectionPayload] = None, target: Optional[str] = Query(None)):
    """
    Tests ping, DNS resolution, and TCP latency for origin (SFTP NAS),
    destination (S3 / FTP), or both.
    """
    settings = {}
    if payload and payload.settings:
        settings = dict(payload.settings)
        if settings.get("source_profile_id") or settings.get("dest_profile_id"):
            settings = database.resolve_task_config(settings)
    else:
        tasks = database.get_all_tasks()
        if tasks:
            settings = dict(tasks[0])
        else:
            settings = database.get_all_settings()
    result = await asyncio.to_thread(RcloneManager.ping_endpoints, settings, target=target)
    return result

@router.post("/api/tasks/{task_id}/ping")
async def ping_single_task_endpoints(task_id: int, target: Optional[str] = Query(None)):
    """
    Pings the specific origin, destination, or both of an existing task by ID.
    """
    task = database.get_task_by_id(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Tarea no encontrada.")
    result = await asyncio.to_thread(RcloneManager.ping_endpoints, task, target=target)
    result["task_alias"] = task.get("alias")
    result["task_name"] = task.get("name")
    return result

# --- WebSocket Real-Time Channel ---
@router.websocket("/ws")
async def websocket_live_channel(websocket: WebSocket):
    """
    Live real-time WebSocket connection for DataSync Manager frontend.
    Pushes status updates, task runner events, and file transfer progress
    without requiring constant client-side HTTP polling.
    """
    await ws_manager.connect(websocket)
    try:
        # Send initial full state immediately upon connection
        initial_stats = get_current_system_status()
        
        await websocket.send_text(json.dumps({
            "type": "initial_state",
            "data": {
                "stats": initial_stats,
                "server_time": datetime.now().isoformat()
            }
        }))

        while True:
            raw_text = await websocket.receive_text()
            try:
                msg = json.loads(raw_text)
                action = msg.get("action")
                if action == "ping":
                    await websocket.send_text(json.dumps({"type": "pong", "data": {"timestamp": datetime.now().isoformat()}}))
                elif action == "refresh":
                    st = get_current_system_status()
                    await websocket.send_text(json.dumps({
                        "type": "status_update",
                        "data": st
                    }))
            except Exception:
                pass
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception as e:
        logger.exception(f"Error inesperado en WebSocket: {e}")
        ws_manager.disconnect(websocket)

# --- Settings Endpoints ---
@router.get("/api/config")
async def get_config():
    raw = database.get_all_settings()
    # Mask sensitive credentials for security in frontend
    masked = dict(raw)
    masked["has_source_pass"] = bool(raw.get("source_pass"))
    masked["has_s3_secret"] = bool(raw.get("s3_secret_key"))
    masked["has_ftp_pass"] = bool(raw.get("ftp_pass"))
    
    # Don't send raw passwords to UI unless user explicitly changes them
    masked["source_pass"] = "********" if raw.get("source_pass") else ""
    masked["s3_secret_key"] = "********" if raw.get("s3_secret_key") else ""
    masked["ftp_pass"] = "********" if raw.get("ftp_pass") else ""
    return masked

@router.post("/api/config")
async def save_config(payload: SettingsPayload):
    current = database.get_all_settings()
    data = payload.model_dump()
    
    # Preserve existing passwords if user didn't enter a new one (e.g. left masked or empty)
    if not data.get("source_pass") or data.get("source_pass") == "********":
        data["source_pass"] = current.get("source_pass", "")
        
    if not data.get("s3_secret_key") or data.get("s3_secret_key") == "********":
        data["s3_secret_key"] = current.get("s3_secret_key", "")
        
    if not data.get("ftp_pass") or data.get("ftp_pass") == "********":
        data["ftp_pass"] = current.get("ftp_pass", "")
        
    database.update_settings(data)
    
    # Re-generate rclone configuration file
    try:
        RcloneManager.generate_config_file(data)
        database.add_log("INFO", "Configuración de remotos y programación actualizada correctamente.")
    except Exception as e:
        database.add_log("ERROR", f"Error generando rclone.conf: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error actualizando configuración rclone: {str(e)}")
        
    return {"status": "success", "message": "Configuración guardada exitosamente."}

# --- Connectivity Tests ---
@router.post("/api/config/test-source")
async def test_source_conn(payload: Optional[TestConnectionPayload] = None):
    settings = database.get_all_settings()
    if payload and payload.settings:
        task_id = payload.settings.get("id")
        task_alias = payload.settings.get("alias")
        existing_task = None
        if task_id:
            try:
                existing_task = database.get_task_by_id(int(task_id))
            except (ValueError, TypeError):
                pass
        if not existing_task and task_alias:
            existing_task = database.get_task_by_alias(str(task_alias))

        for k, v in payload.settings.items():
            if v == "********" or (not v and k in ("source_pass", "s3_secret_key", "ftp_pass")):
                if existing_task and existing_task.get(k):
                    settings[k] = existing_task[k]
                elif k in settings:
                    continue
            else:
                settings[k] = v
            
    if payload and payload.settings and (payload.settings.get("source_profile_id") or payload.settings.get("dest_profile_id")):
        settings = database.resolve_task_config(settings)

    success, msg = RcloneManager.test_source_connection(settings)
    return {"success": success, "message": msg}

@router.post("/api/config/test-dest")
async def test_dest_conn(payload: Optional[TestConnectionPayload] = None):
    settings = database.get_all_settings()
    if payload and payload.settings:
        task_id = payload.settings.get("id")
        task_alias = payload.settings.get("alias")
        existing_task = None
        if task_id:
            try:
                existing_task = database.get_task_by_id(int(task_id))
            except (ValueError, TypeError):
                pass
        if not existing_task and task_alias:
            existing_task = database.get_task_by_alias(str(task_alias))

        for k, v in payload.settings.items():
            if v == "********" or (not v and k in ("source_pass", "s3_secret_key", "ftp_pass")):
                if existing_task and existing_task.get(k):
                    settings[k] = existing_task[k]
                elif k in settings:
                    continue
            else:
                settings[k] = v
            
    if payload and payload.settings and (payload.settings.get("source_profile_id") or payload.settings.get("dest_profile_id")):
        settings = database.resolve_task_config(settings)

    success, msg = RcloneManager.test_dest_connection(settings)
    return {"success": success, "message": msg}

# --- Files Explorer & Retry Endpoints ---
@router.get("/api/files")
async def list_files(
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=5, le=100),
    status: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    task_alias: Optional[str] = Query(None)
):
    data = database.get_files_paginated(
        page=page, 
        per_page=per_page, 
        status=status, 
        search=search,
        task_alias=task_alias
    )
    for item in data.get("items", []):
        f_id = item.get("id")
        if f_id in sync_engine.active_progress:
            active = sync_engine.active_progress[f_id]
            item["progress_pct"] = active.get("percentage", 0.0)
            item["live_speed"] = active.get("speed", 0.0)
            item["live_eta"] = active.get("eta", None)
        elif item.get("status") == "completed":
            item["progress_pct"] = 100.0
        elif item.get("status") == "pending":
            item["progress_pct"] = 0.0
    return data

@router.post("/api/files/{file_id}/retry")
async def retry_single_file(file_id: int):
    success = database.retry_file(file_id)
    if not success:
        raise HTTPException(status_code=404, detail="Archivo no encontrado.")
    database.add_log("INFO", f"Archivo ID #{file_id} reencolado para transferencia manual.")
    return {"status": "success", "message": "Archivo reencolado para transferencia."}

@router.post("/api/files/retry-all-errors")
async def retry_all_error_files():
    count = database.retry_all_errors()
    database.add_log("INFO", f"Se reencolaron {count} archivos que tenían estado de error.")
    return {"status": "success", "count": count, "message": f"{count} archivos reencolados."}

# --- Logs & History Endpoints ---
@router.get("/api/logs")
async def list_logs(limit: int = Query(50, ge=10, le=200)):
    return database.get_logs(limit=limit)

@router.get("/api/history")
async def list_history(limit: int = Query(15, ge=5, le=50)):
    return database.get_sync_history(limit=limit)

# --- Contingency & OS Autostart Service Endpoints ---
@router.get("/api/service/status")
async def get_service_status():
    system = platform.system()
    home = Path.home()
    is_installed = False
    boot_without_login = False
    service_path = ""
    
    if system == "Darwin":
        daemon_path = Path("/Library/LaunchDaemons/com.syncdata.sftp_s3.plist")
        agent_path = home / "Library" / "LaunchAgents" / "com.syncdata.sftp_s3.plist"
        if daemon_path.exists():
            is_installed = True
            boot_without_login = True
            service_path = str(daemon_path)
        elif agent_path.exists():
            is_installed = True
            boot_without_login = False
            service_path = str(agent_path)
        else:
            service_path = str(daemon_path)
    elif system == "Linux":
        unit_path = Path("/etc/systemd/system/syncdata-sftp-s3.service")
        user_unit = home / ".config" / "systemd" / "user" / "syncdata-sftp-s3.service"
        if unit_path.exists():
            is_installed = True
            boot_without_login = True
            service_path = str(unit_path)
        elif user_unit.exists():
            is_installed = True
            boot_without_login = False
            service_path = str(user_unit)
        else:
            service_path = str(unit_path)
    elif system == "Windows":
        task_name = "DataSyncManager_Boot"
        try:
            res = subprocess.run(
                ["schtasks", "/Query", "/TN", task_name],
                capture_output=True,
                timeout=3
            )
            if res.returncode == 0:
                is_installed = True
                boot_without_login = True
                service_path = f"TaskScheduler:\\{task_name}"
        except Exception:
            pass
        if not is_installed:
            appdata = os.environ.get("APPDATA")
            startup_script = Path(appdata) / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Startup" / "DataSyncPro_AutoStart.vbs" if appdata else None
            if startup_script and startup_script.exists():
                is_installed = True
                boot_without_login = False
                service_path = str(startup_script)
            else:
                service_path = f"TaskScheduler:\\{task_name}"
        
    venv_py = BASE_DIR / "venv" / ("Scripts/pythonw.exe" if system == "Windows" else "bin/python")
    if system == "Windows" and not venv_py.exists():
        venv_py = BASE_DIR / "venv" / "Scripts/python.exe"
    py_exec = str(venv_py) if venv_py.exists() else sys.executable
    
    return {
        "os": system,
        "is_installed": is_installed,
        "boot_without_login": boot_without_login,
        "service_path": service_path,
        "python_path": py_exec,
        "app_dir": str(BASE_DIR)
    }

@router.post("/api/service/install")
async def install_os_service():
    system = platform.system()
    venv_py = BASE_DIR / "venv" / ("Scripts/pythonw.exe" if system == "Windows" else "bin/python")
    if system == "Windows" and not venv_py.exists():
        venv_py = BASE_DIR / "venv" / "Scripts/python.exe"
    py_exec = str(venv_py) if venv_py.exists() else sys.executable
    app_dir = str(BASE_DIR)
    
    if system == "Darwin":
        is_root = hasattr(os, "geteuid") and os.geteuid() == 0
        if is_root:
            plist_path = Path("/Library/LaunchDaemons/com.syncdata.sftp_s3.plist")
            run_user = os.environ.get("SUDO_USER") or os.environ.get("USER") or "root"
            plist_content = f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.syncdata.sftp_s3</string>
    <key>UserName</key>
    <string>{run_user}</string>
    <key>ProgramArguments</key>
    <array>
        <string>{py_exec}</string>
        <string>{app_dir}/main.py</string>
    </array>
    <key>WorkingDirectory</key>
    <string>{app_dir}</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>{app_dir}/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>StandardOutPath</key>
    <string>{app_dir}/data/service.log</string>
    <key>StandardErrorPath</key>
    <string>{app_dir}/data/service_error.log</string>
</dict>
</plist>
"""
            plist_path.write_text(plist_content, encoding="utf-8")
            os.chmod(plist_path, 0o644)
            try:
                subprocess.run(["launchctl", "bootout", "system/com.syncdata.sftp_s3"], capture_output=True)
                subprocess.run(["launchctl", "bootstrap", "system", str(plist_path)], capture_output=True, check=True)
                database.add_log("INFO", "LaunchDaemon global instalado en macOS para arranque al encender sin iniciar sesión.")
                return {
                    "success": True,
                    "message": f"LaunchDaemon instalado en {plist_path}. Iniciará automáticamente al encender el Mac sin iniciar sesión."
                }
            except Exception:
                return {
                    "success": True,
                    "message": f"Archivo plist creado en {plist_path}. Actívalo con: sudo launchctl bootstrap system {plist_path}"
                }
        return {
            "success": False,
            "message": "Para iniciar en macOS al encender SIN iniciar sesión (LaunchDaemon) se requieren permisos sudo. Ejecuta en terminal: sudo ./scripts/install_service.sh"
        }
    elif system == "Windows":
        import tempfile
        task_name = "DataSyncManager_Boot"
        clean_py = py_exec.replace("/", "\\")
        clean_dir = str(BASE_DIR).replace("/", "\\")
        clean_main = str(Path(app_dir) / "main.py").replace("/", "\\")
        task_xml = f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>DataSync Manager - Auto-start on system boot without user login</Description>
  </RegistrationInfo>
  <Triggers>
    <BootTrigger>
      <Enabled>true</Enabled>
      <Delay>PT15S</Delay>
    </BootTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>S-1-5-18</UserId>
      <RunLevel>HighestAvailable</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>true</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>7</Priority>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{clean_py}</Command>
      <Arguments>"{clean_main}"</Arguments>
      <WorkingDirectory>{clean_dir}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""
        tmp_xml_path = None
        try:
            with tempfile.NamedTemporaryFile("w", suffix=".xml", delete=False, encoding="utf-16") as tmp:
                tmp.write(task_xml)
                tmp_xml_path = tmp.name
            res = subprocess.run(
                ["schtasks", "/Create", "/TN", task_name, "/XML", tmp_xml_path, "/F"],
                capture_output=True,
                text=True,
                timeout=10
            )
            if res.returncode == 0:
                database.add_log("INFO", f"Tarea de arranque al encender ({task_name}) registrada en Windows como SYSTEM.")
                return {
                    "success": True,
                    "message": f"Servicio de arranque registrado en Windows ({task_name}). Iniciará automáticamente al encender la PC sin iniciar sesión."
                }
            return {
                "success": False,
                "message": "Se requieren permisos de Administrador en Windows para arrancar sin iniciar sesión. Haz clic derecho en scripts\\install_service_windows.bat y selecciona 'Ejecutar como administrador'."
            }
        except Exception as e:
            return {
                "success": False,
                "message": f"No se pudo registrar la tarea de sistema ({e}). Ejecuta scripts\\install_service_windows.bat como Administrador."
            }
        finally:
            if tmp_xml_path and os.path.exists(tmp_xml_path):
                try:
                    os.unlink(tmp_xml_path)
                except Exception:
                    pass
    elif system == "Linux":
        is_root = hasattr(os, "geteuid") and os.geteuid() == 0
        if is_root:
            service_file = Path("/etc/systemd/system/syncdata-sftp-s3.service")
            run_user = os.environ.get("SUDO_USER") or os.environ.get("USER") or "root"
            content = f"""[Unit]
Description=DataSync Manager SFTP to S3/FTP Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User={run_user}
WorkingDirectory={app_dir}
Environment="PATH={app_dir}/bin:/usr/local/bin:/usr/bin:/bin"
ExecStart={py_exec} {app_dir}/main.py
Restart=always
RestartSec=10
StandardOutput=append:{app_dir}/data/service.log
StandardError=append:{app_dir}/data/service_error.log

[Install]
WantedBy=multi-user.target
"""
            service_file.write_text(content, encoding="utf-8")
            try:
                subprocess.run(["systemctl", "daemon-reload"], capture_output=True)
                subprocess.run(["systemctl", "enable", "--now", "syncdata-sftp-s3.service"], capture_output=True, check=True)
                database.add_log("INFO", "Servicio systemd global configurado y activado en Linux.")
                return {
                    "success": True,
                    "message": f"Servicio systemd global activado ({service_file}). Arrancará al encender el equipo sin iniciar sesión."
                }
            except Exception:
                return {
                    "success": True,
                    "message": f"Unidad creada en {service_file}. Actívala con: sudo systemctl enable --now syncdata-sftp-s3.service"
                }
        return {
            "success": False,
            "message": "Para iniciar en Linux al encender SIN iniciar sesión se requieren permisos sudo. Ejecuta en terminal: sudo ./scripts/install_service.sh"
        }
    else:
        return {
            "success": False,
            "message": f"Sistema operativo '{system}' no soportado para instalación automática de servicio."
        }
