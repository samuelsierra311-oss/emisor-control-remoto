import os
import re
import time
import json
import uuid
import base64
import tempfile
import threading
import requests as http_requests
from flask import Flask, request, jsonify, Response, send_file

try:
    import yt_dlp
    HAS_YTDLP = True
except Exception:
    HAS_YTDLP = False
from flask_sock import Sock

app = Flask(__name__)
sock = Sock(app)

SECRET_TOKEN = os.environ.get("SECRET_TOKEN", "CAMBIA_ESTE_TOKEN_SEGURO")
OFFLINE_AFTER = 10

DEFAULT_AI_KEYS = [
    os.environ.get("GEMINI_API_KEY_1", "API_KEY_1_POR_DEFECTO"),
    os.environ.get("GEMINI_API_KEY_2", "API_KEY_2_POR_DEFECTO"),
    os.environ.get("GEMINI_API_KEY_3", "API_KEY_3_POR_DEFECTO"),
    os.environ.get("GEMINI_API_KEY_4", "API_KEY_4_POR_DEFECTO"),
    os.environ.get("GEMINI_API_KEY_5", "API_KEY_5_POR_DEFECTO"),
]


AI_KEYS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ai_keys_store.json")


class KeyRotator5:
    def __init__(self, keys):
        self.lock = threading.Lock()
        loaded = None
        try:
            if os.path.isfile(AI_KEYS_FILE):
                with open(AI_KEYS_FILE, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if isinstance(d, list) and d:
                        loaded = [str(x).strip() for x in d if str(x).strip()]
        except Exception:
            loaded = None
        base = loaded if loaded else list(keys)
        if not base:
            base = ["API_KEY_1_POR_DEFECTO"]
        self.keys = base
        self.cooldowns = [0.0] * len(self.keys)
        self.cursor = 0

    def set_keys(self, new_keys):
        with self.lock:
            cleaned = [str(k).strip() for k in (new_keys or []) if str(k).strip()]
            if not cleaned:
                cleaned = ["API_KEY_1_POR_DEFECTO"]
            self.keys = cleaned
            self.cooldowns = [0.0] * len(cleaned)
            self.cursor = 0
            try:
                with open(AI_KEYS_FILE, "w", encoding="utf-8") as f:
                    json.dump(cleaned, f)
            except Exception:
                pass

    def get_keys_info(self):
        now = time.time()
        with self.lock:
            return [{"index": i + 1, "key": self.keys[i], "available": now >= self.cooldowns[i]} for i in range(len(self.keys))]

    def call_gemini_parts(self, parts, system_instruction=""):
        with self.lock:
            total = len(self.keys)
            order = [(self.cursor + i) % total for i in range(total)]
            self.cursor = (self.cursor + 1) % total
        last_err = "Sin claves configuradas"
        for idx in order:
            k = self.keys[idx]
            if not k or k.startswith("API_KEY_") or time.time() < self.cooldowns[idx]:
                continue
            url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={k}"
            payload = {"contents": [{"parts": parts}]}
            if system_instruction:
                payload["systemInstruction"] = {"parts": [{"text": system_instruction}]}
            try:
                r = http_requests.post(url, json=payload, timeout=22)
                if r.status_code == 429:
                    with self.lock:
                        self.cooldowns[idx] = time.time() + 25.0
                    last_err = f"Clave #{idx+1} en limite (429)"
                    continue
                if r.status_code != 200:
                    last_err = f"Clave #{idx+1} error {r.status_code}"
                    continue
                cands = r.json().get("candidates", [])
                if cands:
                    txt = "".join(p.get("text", "") for p in cands[0].get("content", {}).get("parts", [])).strip()
                    if txt:
                        return True, txt, idx + 1
            except Exception as e:
                last_err = f"Clave #{idx+1}: {e}"
        return False, f"Fallo con {total} APIs ({last_err})", None

    def call_gemini(self, prompt_text, system_instruction=""):
        return self.call_gemini_parts([{"text": prompt_text}], system_instruction=system_instruction)


rotator = KeyRotator5(DEFAULT_AI_KEYS)
lock = threading.Lock()
devices = {}
receptor_sockets = {}
emitter_sockets = set()
command_queues = {}
audit_logs = []


def _log(msg):
    ts = time.strftime("%H:%M:%S")
    audit_logs.append(f"[{ts}] {msg}")
    if len(audit_logs) > 120:
        del audit_logs[0:len(audit_logs) - 120]


def authorized_token(tok):
    return tok == SECRET_TOKEN


def authorized_req():
    auth = request.headers.get("Authorization", "")
    qt = request.args.get("token", "")
    return auth == f"Bearer {SECRET_TOKEN}" or qt == SECRET_TOKEN


@app.before_request
def guard():
    if request.path.startswith("/api/") and not authorized_req():
        return jsonify({"ok": False, "error": "No autorizado"}), 401


def _upsert_device(dev_id, data, from_ws=False):
    with lock:
        prev = devices.get(dev_id, {})
        live_enabled = data.get("live_view_enabled", prev.get("live_view_enabled", False))
        frame = data.get("frame_jpeg_b64") if live_enabled else None
        if frame is None and live_enabled:
            frame = prev.get("frame_jpeg_b64")
        if not live_enabled:
            frame = None
        devices[dev_id] = {
            "device_id": dev_id,
            "device_name": data.get("device_name") or prev.get("device_name", dev_id),
            "live_view_enabled": bool(live_enabled),
            "screen": data.get("screen") or prev.get("screen", [1920, 1080]),
            "sys_info": data.get("sys_info") or prev.get("sys_info", {}),
            "external_devices": data.get("external_devices", prev.get("external_devices", [])),
            "frame_jpeg_b64": frame,
            "transport": "websocket" if from_ws else prev.get("transport", "http"),
            "last_seen": time.time(),
        }


def _dispatch_command(dev_id, cmd):
    delivered = False
    with lock:
        ws = receptor_sockets.get(dev_id)
        if ws is not None:
            try:
                ws.send(json.dumps({"event": "command", "command": cmd}))
                delivered = True
            except Exception:
                receptor_sockets.pop(dev_id, None)
        if not delivered:
            command_queues.setdefault(dev_id, []).append(cmd)
        _log(f"Comando -> {dev_id}: {cmd.get('type')}")
    return delivered


@sock.route("/ws")
def ws_endpoint(ws):
    registered_id = None
    is_emitter = False
    try:
        while True:
            raw = ws.receive()
            if raw is None:
                break
            msg = json.loads(raw)
            ev = msg.get("event")
            if ev == "register_emisor":
                if not authorized_token(msg.get("token", "")):
                    break
                is_emitter = True
                with lock:
                    emitter_sockets.add(ws)
            elif ev == "emisor_cmd" and is_emitter:
                dev_id = msg.get("device_id")
                cmd_obj = msg.get("command") or {}
                if dev_id and cmd_obj.get("type"):
                    _dispatch_command(dev_id, cmd_obj)
            elif ev in ("register_receptor", "heartbeat"):
                if ev == "register_receptor" and not authorized_token(msg.get("token", "")):
                    break
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    registered_id = dev_id
                    with lock:
                        receptor_sockets[dev_id] = ws
                        pending = command_queues.pop(dev_id, [])
                        em_Snapshot = list(emitter_sockets)
                    _upsert_device(dev_id, msg, from_ws=True)
                    fb64 = msg.get("frame_jpeg_b64")
                    if fb64 and msg.get("live_view_enabled") and em_Snapshot:
                        frame_pkt = json.dumps({"event": "frame", "device_id": dev_id, "frame_jpeg_b64": fb64})
                        dead = []
                        for ews in em_Snapshot:
                            try:
                                ews.send(frame_pkt)
                            except Exception:
                                dead.append(ews)
                        if dead:
                            with lock:
                                for dws in dead:
                                    emitter_sockets.discard(dws)
                    for cmd in pending:
                        try:
                            ws.send(json.dumps({"event": "command", "command": cmd}))
                        except Exception:
                            break
            elif ev == "details_update":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    _upsert_device(dev_id, msg, from_ws=True)
            elif ev == "external_devices":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        if dev_id in devices:
                            devices[dev_id]["external_devices"] = msg.get("items", [])
            elif ev == "apps_list":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        if dev_id in devices:
                            devices[dev_id]["apps"] = msg.get("apps", [])
            elif ev == "running_apps_list":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        if dev_id in devices:
                            devices[dev_id]["running_apps"] = msg.get("items", [])
            elif ev == "clipboard_content":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        if dev_id in devices:
                            devices[dev_id]["clipboard_text"] = msg.get("text", "")
            elif ev == "library_index":
                items_in = msg.get("items") or []
                with lock:
                    st = _load_drive_store()
                    existing_by_id = {x.get("id"): x for x in st.get("items", []) if isinstance(x, dict) and x.get("id")}
                    merged = []
                    for it in items_in:
                        if not isinstance(it, dict):
                            continue
                        prev = existing_by_id.get(it.get("id"), {})
                        merged.append({**prev, **it})
                    seen_ids = {x.get("id") for x in merged}
                    for it in st.get("items", []):
                        if isinstance(it, dict) and it.get("id") not in seen_ids and it.get("drive_url"):
                            merged.append(it)
                    st["items"] = merged[:200]
                    _save_drive_store(st)
            elif ev == "music_search_results":
                req_id = str(msg.get("req_id") or "")
                res_list = msg.get("results") or []
                with lock:
                    waiter = music_search_waiters.get(req_id)
                    if waiter is not None:
                        waiter["results"] = res_list
                        waiter["ev"].set()
            elif ev == "app_launch_result":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        _log(f"App -> {dev_id}: {msg.get('message', '')}")
            elif ev == "update_progress":
                dev_id = msg.get("device_id") or registered_id
                if dev_id:
                    with lock:
                        em_snap = list(emitter_sockets)
                    pkt = json.dumps({
                        "event": "update_progress",
                        "device_id": dev_id,
                        "pct": msg.get("pct", 0),
                        "stage": msg.get("stage", ""),
                    })
                    for ews in em_snap:
                        try:
                            ews.send(pkt)
                        except Exception:
                            pass
    except Exception:
        pass
    finally:
        with lock:
            if is_emitter:
                emitter_sockets.discard(ws)
            if registered_id and receptor_sockets.get(registered_id) is ws:
                receptor_sockets.pop(registered_id, None)


@app.route("/api/receptor/heartbeat", methods=["POST"])
def http_heartbeat():
    data = request.get_json(silent=True) or {}
    dev_id = data.get("device_id")
    if not dev_id:
        return jsonify({"ok": False, "error": "Falta device_id"}), 400
    _upsert_device(dev_id, data, from_ws=False)
    with lock:
        cmds = command_queues.pop(dev_id, [])
    return jsonify({"ok": True, "commands": cmds})


@app.route("/api/devices", methods=["GET"])
def list_devices():
    now = time.time()
    out = []
    with lock:
        for dev_id, d in devices.items():
            age = round(now - d["last_seen"], 1)
            out.append({
                "device_id": dev_id,
                "device_name": d["device_name"],
                "online": age <= OFFLINE_AFTER,
                "seconds_ago": age,
                "transport": d.get("transport", "http"),
                "live_view_enabled": bool(d.get("live_view_enabled", False)),
                "screen": d.get("screen", [1920, 1080]),
                "sys_info": d.get("sys_info", {}),
                "external_devices": d.get("external_devices", []),
                "apps": d.get("apps", []),
                "running_apps": d.get("running_apps", []),
                "clipboard_text": d.get("clipboard_text", ""),
                "frame_jpeg_b64": d.get("frame_jpeg_b64") if d.get("live_view_enabled") else None,
            })
        logs_copy = list(audit_logs[-35:])
    return jsonify({"ok": True, "devices": out, "logs": logs_copy, "ai_keys": rotator.get_keys_info()})


@app.route("/api/ai/keys", methods=["POST"])
def update_ai_keys():
    body = request.get_json(silent=True) or {}
    rotator.set_keys(body.get("keys", []))
    return jsonify({"ok": True, "ai_keys": rotator.get_keys_info()})


def _interpret_voice_or_text(prompt_text):
    low = (prompt_text or "").lower().strip()
    url_match = re.search(r"(https?://\S+|www\.\S+)", prompt_text or "")
    if ("chrome" in low or "navegador" in low or "link" in low or "enlace" in low) and (
        "con este link" in low or "este enlace" in low or ("link" in low and not url_match and "busca" not in low)
    ):
        return {
            "reply": "Pega el enlace aqui y presiona Enter para abrirlo en la PC.",
            "needs_input": {"input_type": "url", "command_type": "open_url"},
            "commands": []
        }
    search_m = re.search(r"(?:abre\s+chrome\s+y\s+busca|busca\s+en\s+chrome|busca)\s+(.+)", low)
    if search_m and "link" not in low:
        q = search_m.group(1).strip()
        return {"reply": f"Buscando '{q}' en la PC...", "needs_input": None, "commands": [{"type": "search_web", "query": q}]}
    open_m = re.search(r"(?:abre|abrir|lanza|ejecuta)\s+(?:la\s+app\s+|el\s+programa\s+|aplicacion\s+)?(.+)", low)
    if open_m and "chrome y busca" not in low:
        app_q = open_m.group(1).strip()
        return {"reply": f"Abriendo '{app_q}'...", "needs_input": None, "commands": [{"type": "launch_app", "app_name": app_q}]}
    return None


@app.route("/api/devices/<dev_id>/ai-chat", methods=["POST"])
def ai_chat(dev_id):
    body = request.get_json(silent=True) or {}
    prompt_text = (body.get("prompt") or "").strip()
    if not prompt_text:
        return jsonify({"ok": False, "error": "Mensaje vacio"}), 400
    preset = _interpret_voice_or_text(prompt_text)
    if preset:
        for c in preset.get("commands", []):
            _dispatch_command(dev_id, c)
        return jsonify({"ok": True, "reply": preset["reply"], "needs_input": preset["needs_input"], "commands": preset["commands"], "used_key": "regla_local"})
    with lock:
        dev_info = devices.get(dev_id, {})
    sys_inst = 'Responde breve en espanol. Si envias comandos, agrega al final {"commands":[{"type":"launch_app","app_name":"..."}]}'
    ok, ai_text, key_num = rotator.call_gemini(f"Dispositivo: {json.dumps(dev_info.get('sys_info', {}), ensure_ascii=False)}\nOrden: {prompt_text}", sys_inst)
    dispatched = []
    if ok:
        m = re.search(r"\{[\s\S]*\"commands\"[\s\S]*\}", ai_text)
        if m:
            try:
                parsed = json.loads(m.group(0))
                for c in parsed.get("commands", []):
                    if isinstance(c, dict) and c.get("type") in ("launch_app", "search_web", "open_url", "create_desktop", "switch_desktop", "lock_pc", "request_details"):
                        _dispatch_command(dev_id, c)
                        dispatched.append(c)
            except Exception:
                pass
    if not ok:
        return jsonify({"ok": False, "error": ai_text}), 502
    return jsonify({"ok": True, "reply": ai_text, "needs_input": None, "commands": dispatched, "used_key": f"API #{key_num}"})


@app.route("/api/devices/<dev_id>/command", methods=["POST"])
def send_command(dev_id):
    cmd = request.get_json(silent=True) or {}
    if not cmd.get("type"):
        return jsonify({"ok": False, "error": "Falta type"}), 400
    live = _dispatch_command(dev_id, cmd)
    return jsonify({"ok": True, "live_ws": live, "command": cmd})


MEDIA_BLOB_DIR = os.path.join(tempfile.gettempdir(), "emisor_media_blobs")
os.makedirs(MEDIA_BLOB_DIR, exist_ok=True)
media_blob_meta = {}


def _cleanup_old_blobs():
    now = time.time()
    with lock:
        expired = [bid for bid, m in media_blob_meta.items() if now - m.get("ts", 0) > 600]
        for bid in expired:
            m = media_blob_meta.pop(bid, None)
            if m and os.path.isfile(m.get("path", "")):
                try:
                    os.remove(m["path"])
                except Exception:
                    pass


@app.route("/api/media_blob", methods=["POST"])
def upload_media_blob():
    _cleanup_old_blobs()
    raw = request.get_data() or b""
    if not raw or len(raw) > 45 * 1024 * 1024:
        return jsonify({"ok": False, "error": "Archivo vacío o supera 45 MB"}), 400
    raw_fn = os.path.basename(request.headers.get("X-Filename", "media.bin") or "media.bin")
    safe_fn = re.sub(r"[^A-Za-z0-9._-]", "_", raw_fn)[:60] or "media.bin"
    bid = uuid.uuid4().hex
    p = os.path.join(MEDIA_BLOB_DIR, f"{bid}_{safe_fn}")
    with open(p, "wb") as f:
        f.write(raw)
    mime = request.headers.get("X-Mime") or request.content_type or "application/octet-stream"
    with lock:
        media_blob_meta[bid] = {"path": p, "filename": safe_fn, "mime": mime, "ts": time.time()}
    base = request.url_root.rstrip("/")
    tok_q = SECRET_TOKEN
    return jsonify({"ok": True, "blob_id": bid, "url": f"{base}/api/media_blob/{bid}?token={tok_q}", "filename": safe_fn})


@app.route("/api/media_blob/<blob_id>", methods=["GET"])
def download_media_blob(blob_id):
    with lock:
        m = media_blob_meta.get(blob_id)
    if not m or not os.path.isfile(m.get("path", "")):
        return jsonify({"ok": False, "error": "No encontrado"}), 404
    return send_file(m["path"], mimetype=m.get("mime", "application/octet-stream"), download_name=m.get("filename", "media.bin"))


DRIVE_ROOT_URL = "https://drive.google.com/drive/folders/11RmFdS0BOj27SouKPjYZd0DkHp6O45G_"
DRIVE_MEDIA_FOLDER_URL = "https://drive.google.com/drive/folders/10MfTpojXGcx8KBiU0-VDnOh92mflf64R"
DRIVE_LIBRARY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "drive_library_store.json")


def _load_drive_store():
    default = {
        "folder_url": DRIVE_MEDIA_FOLDER_URL,
        "root_url": DRIVE_ROOT_URL,
        "bridge_url": os.environ.get("DRIVE_BRIDGE_URL", ""),
        "items": [],
    }
    try:
        if os.path.isfile(DRIVE_LIBRARY_FILE):
            with open(DRIVE_LIBRARY_FILE, "r", encoding="utf-8") as f:
                d = json.load(f) or {}
                if isinstance(d, dict):
                    default.update(d)
    except Exception:
        pass
    return default


def _save_drive_store(st):
    try:
        with open(DRIVE_LIBRARY_FILE, "w", encoding="utf-8") as f:
            json.dump(st, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def _infer_kind_from_mime(mime, name):
    m = (mime or "").lower()
    n = (name or "").lower()
    if m.startswith("audio/") or n.endswith((".wav", ".ogg")):
        return "audio"
    if n.endswith((".mp3", ".m4a", ".flac", ".aac")):
        return "music"
    if m.startswith("video/") or n.endswith((".mp4", ".webm", ".mkv", ".mov", ".avi", ".3gp")):
        return "video"
    return "image"


@app.route("/api/drive/config", methods=["GET", "POST"])
def api_drive_config():
    with lock:
        st = _load_drive_store()
        if request.method == "POST":
            body = request.get_json(silent=True) or {}
            if "bridge_url" in body:
                st["bridge_url"] = str(body.get("bridge_url") or "").strip()
            if body.get("folder_url"):
                st["folder_url"] = str(body.get("folder_url") or "").strip()
            _save_drive_store(st)
        return jsonify({
            "ok": True,
            "bridge_url": st.get("bridge_url", ""),
            "folder_url": st.get("folder_url", DRIVE_MEDIA_FOLDER_URL),
            "root_url": st.get("root_url", DRIVE_ROOT_URL),
        })


@app.route("/api/library", methods=["GET"])
def api_library_list():
    dev_id = (request.args.get("device_id") or "").strip()
    if dev_id:
        _dispatch_command(dev_id, {"type": "library_list"})
    with lock:
        st = _load_drive_store()
    bridge = (st.get("bridge_url") or "").strip()
    items = list(st.get("items", []))
    if bridge:
        try:
            r = http_requests.get(bridge, timeout=8)
            j = r.json() if r.status_code == 200 else {}
            if j.get("ok") and isinstance(j.get("items"), list):
                by_fid = {x.get("drive_file_id"): x for x in items if x.get("drive_file_id")}
                for g in j["items"]:
                    fid = g.get("drive_file_id")
                    if not fid:
                        continue
                    if fid not in by_fid:
                        k = _infer_kind_from_mime(g.get("mime", ""), g.get("name", ""))
                        items.insert(0, {
                            "id": "drv_" + fid[:10],
                            "name": g.get("name", "Archivo Drive"),
                            "kind": k,
                            "mime": g.get("mime", ""),
                            "drive_url": g.get("drive_url", ""),
                            "drive_file_id": fid,
                            "size": g.get("size", 0),
                            "created_ts": g.get("created_ts", int(time.time())),
                        })
                with lock:
                    st2 = _load_drive_store()
                    st2["items"] = items[:200]
                    _save_drive_store(st2)
        except Exception:
            pass
    return jsonify({
        "ok": True,
        "items": items,
        "folder_url": st.get("folder_url", DRIVE_MEDIA_FOLDER_URL),
        "root_url": st.get("root_url", DRIVE_ROOT_URL),
        "bridge_connected": bool(bridge),
    })


@app.route("/api/library/upload", methods=["POST"])
def api_library_upload():
    body = request.get_json(silent=True) or {}
    dev_id = str(body.get("device_id") or "").strip()
    name = str(body.get("name") or body.get("filename") or f"item_{int(time.time())}.bin").strip()
    kind = str(body.get("kind") or _infer_kind_from_mime(body.get("mime", ""), name)).lower()
    mime = str(body.get("mime") or ("audio/wav" if kind == "audio" else ("video/mp4" if kind == "video" else "image/jpeg")))
    data_b64 = body.get("data_b64") or ""
    url_src = str(body.get("url") or "").strip()
    query_mus = str(body.get("query") or "").strip()
    item_id = uuid.uuid4().hex[:12]
    drive_url = url_src
    drive_fid = ""
    blob_url = ""

    with lock:
        bridge = (_load_drive_store().get("bridge_url") or "").strip()

    if bridge and data_b64:
        try:
            r = http_requests.post(bridge, json={"action": "upload", "name": name, "mime": mime, "data_b64": data_b64}, timeout=35)
            jr = r.json() if r.status_code == 200 else {}
            if jr.get("ok") and jr.get("drive_url"):
                drive_url = jr["drive_url"]
                drive_fid = jr.get("drive_file_id", "")
        except Exception:
            pass

    if not drive_url and data_b64:
        try:
            raw = base64.b64decode(data_b64)
            bid = uuid.uuid4().hex
            safe_fn = re.sub(r"[^A-Za-z0-9._-]", "_", os.path.basename(name))[:60] or "lib.bin"
            p = os.path.join(MEDIA_BLOB_DIR, f"{bid}_{safe_fn}")
            with open(p, "wb") as f:
                f.write(raw)
            with lock:
                media_blob_meta[bid] = {"path": p, "filename": safe_fn, "mime": mime, "ts": time.time()}
            blob_url = f"{request.url_root.rstrip('/')}/api/media_blob/{bid}?token={SECRET_TOKEN}"
        except Exception:
            pass

    entry = {
        "id": item_id,
        "name": name,
        "kind": kind,
        "mime": mime,
        "drive_url": drive_url or blob_url,
        "drive_file_id": drive_fid,
        "query": query_mus,
        "created_ts": int(time.time()),
    }
    with lock:
        st = _load_drive_store()
        st["items"] = ([entry] + [x for x in st.get("items", []) if x.get("id") != item_id])[:200]
        _save_drive_store(st)

    if dev_id:
        pc_cmd = {"type": "library_save", "id": item_id, "name": name, "kind": kind, "mime": mime, "drive_url": drive_url, "drive_file_id": drive_fid, "query": query_mus}
        if drive_url:
            pc_cmd["url"] = drive_url
        elif blob_url:
            pc_cmd["url"] = blob_url
        elif url_src:
            pc_cmd["url"] = url_src
        elif data_b64 and len(data_b64) < 600000:
            pc_cmd["data_b64"] = data_b64
        _dispatch_command(dev_id, pc_cmd)
    return jsonify({"ok": True, "item": entry, "drive_uploaded": bool(drive_fid)})


@app.route("/api/library/save_audio_ai", methods=["POST"])
def api_library_save_audio_ai():
    body = request.get_json(silent=True) or {}
    data_b64 = body.get("data_b64") or ""
    dev_id = str(body.get("device_id") or "").strip()
    if not data_b64:
        return jsonify({"ok": False, "error": "Sin audio"}), 400
    ai_title = f"Nota_Audio_{time.strftime('%H_%M_%S')}"
    try:
        has_real = any(k and not k.startswith("API_KEY_") for k in rotator.keys)
        if has_real:
            ok_ai, raw_name, _ = rotator.call_gemini_parts(
                [
                    {"inlineData": {"mimeType": "audio/wav", "data": data_b64}},
                    {"text": "Escucha este audio y genera un nombre corto y descriptivo de 2 a 5 palabras en español para guardarlo como archivo (sin extensión, sin comillas)."},
                ],
                system_instruction="Responde SOLO el nombre corto en 2-5 palabras."
            )
            if ok_ai and raw_name:
                cleaned = re.sub(r"[^A-Za-z0-9áéíóúÁÉÍÓÚñÑ _-]", "", raw_name).strip()[:45]
                if len(cleaned) >= 2:
                    ai_title = cleaned
    except Exception:
        pass
    fname = ai_title + ".wav"
    item_id = uuid.uuid4().hex[:12]
    drive_url = ""
    drive_fid = ""
    blob_url = ""
    with lock:
        bridge = (_load_drive_store().get("bridge_url") or "").strip()
    if bridge:
        try:
            r = http_requests.post(bridge, json={"action": "upload", "name": fname, "mime": "audio/wav", "data_b64": data_b64}, timeout=35)
            jr = r.json() if r.status_code == 200 else {}
            if jr.get("ok") and jr.get("drive_url"):
                drive_url = jr["drive_url"]
                drive_fid = jr.get("drive_file_id", "")
        except Exception:
            pass
    try:
        raw = base64.b64decode(data_b64)
        bid = uuid.uuid4().hex
        safe_fn = re.sub(r"[^A-Za-z0-9._-]", "_", fname)[:60] or "nota.wav"
        p = os.path.join(MEDIA_BLOB_DIR, f"{bid}_{safe_fn}")
        with open(p, "wb") as f:
            f.write(raw)
        with lock:
            media_blob_meta[bid] = {"path": p, "filename": safe_fn, "mime": "audio/wav", "ts": time.time()}
        blob_url = f"{request.url_root.rstrip('/')}/api/media_blob/{bid}?token={SECRET_TOKEN}"
    except Exception:
        pass

    entry = {
        "id": item_id,
        "name": fname,
        "kind": "audio",
        "mime": "audio/wav",
        "drive_url": drive_url or blob_url,
        "drive_file_id": drive_fid,
        "created_ts": int(time.time()),
    }
    with lock:
        st = _load_drive_store()
        st["items"] = ([entry] + st.get("items", []))[:200]
        _save_drive_store(st)
    if dev_id:
        _dispatch_command(dev_id, {
            "type": "library_save", "id": item_id, "name": fname, "kind": "audio", "mime": "audio/wav",
            "url": drive_url or blob_url, "drive_url": drive_url, "drive_file_id": drive_fid,
        })
    return jsonify({"ok": True, "ai_title": ai_title, "item": entry, "drive_uploaded": bool(drive_fid)})


@app.route("/api/library/delete", methods=["POST"])
def api_library_delete():
    body = request.get_json(silent=True) or {}
    iid = str(body.get("item_id") or "").strip()
    dev_id = str(body.get("device_id") or "").strip()
    if not iid:
        return jsonify({"ok": False, "error": "Falta item_id"}), 400
    fid = ""
    with lock:
        st = _load_drive_store()
        bridge = (st.get("bridge_url") or "").strip()
        kept = []
        for it in st.get("items", []):
            if it.get("id") == iid:
                fid = str(it.get("drive_file_id") or "")
            else:
                kept.append(it)
        st["items"] = kept
        _save_drive_store(st)
    if bridge and fid:
        try:
            http_requests.post(bridge, json={"action": "delete", "drive_file_id": fid}, timeout=12)
        except Exception:
            pass
    if dev_id:
        _dispatch_command(dev_id, {"type": "library_delete", "item_id": iid})
    return jsonify({"ok": True, "deleted": iid})


music_search_waiters = {}


def _yt_fast_search(q, limit=18):
    items = []
    try:
        hdr = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36", "Accept-Language": "es-ES,es;q=0.9,en;q=0.8"}
        r = http_requests.get("https://www.youtube.com/results", params={"search_query": q}, headers=hdr, timeout=6)
        m = re.search(r"var ytInitialData\s*=\s*(\{.*?\});</script>", r.text)
        if m:
            data = json.loads(m.group(1))
            sections = (
                data.get("contents", {})
                .get("twoColumnSearchResultsRenderer", {})
                .get("primaryContents", {})
                .get("sectionListRenderer", {})
                .get("contents", [])
            )
            for sec in sections:
                for it in sec.get("itemSectionRenderer", {}).get("contents", []):
                    vr = it.get("videoRenderer")
                    if not vr or not vr.get("videoId"):
                        continue
                    vid = vr["videoId"]
                    title = "".join(rn.get("text", "") for rn in (vr.get("title", {}).get("runs") or []))
                    artist = "".join(rn.get("text", "") for rn in (vr.get("ownerText", {}).get("runs") or [])) or "YouTube"
                    dur_txt = vr.get("lengthText", {}).get("simpleText", "") or ""
                    dur_s = 0
                    if dur_txt and ":" in dur_txt:
                        parts = [int(x) for x in dur_txt.split(":") if x.isdigit()]
                        if len(parts) == 2:
                            dur_s = parts[0] * 60 + parts[1]
                        elif len(parts) == 3:
                            dur_s = parts[0] * 3600 + parts[1] * 60 + parts[2]
                    thumbs = vr.get("thumbnail", {}).get("thumbnails") or []
                    art = thumbs[0].get("url", "") if thumbs else ""
                    if title:
                        items.append({
                            "id": vid,
                            "title": title,
                            "artist": artist,
                            "duration": dur_s,
                            "url": f"https://www.youtube.com/watch?v={vid}",
                            "artwork": art,
                            "source": "youtube",
                        })
                    if len(items) >= limit:
                        return items
    except Exception:
        pass
    if not items and HAS_YTDLP:
        try:
            opts = {"quiet": True, "no_warnings": True, "extract_flat": True, "skip_download": True, "noplaylist": True}
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(f"ytsearch{limit}:{q}", download=False)
            for e in (info or {}).get("entries") or []:
                if not isinstance(e, dict):
                    continue
                vid = e.get("id") or ""
                if not vid:
                    continue
                items.append({
                    "id": vid,
                    "title": str(e.get("title") or "Sin título"),
                    "artist": str(e.get("channel") or e.get("uploader") or "YouTube"),
                    "duration": int(e.get("duration") or 0),
                    "url": f"https://www.youtube.com/watch?v={vid}",
                    "artwork": "",
                    "source": "youtube",
                })
        except Exception:
            pass
    return items


@app.route("/api/devices/<dev_id>/music/search", methods=["GET"])
def music_search_on_device(dev_id):
    return music_search()


@app.route("/api/music/search", methods=["GET"])
def music_search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify({"ok": True, "results": []})
    items = _yt_fast_search(q, limit=18)
    if items:
        return jsonify({"ok": True, "results": items, "source": "youtube"})
    try:
        r = http_requests.get("https://itunes.apple.com/search", params={"term": q, "media": "music", "limit": 12}, timeout=6)
        fb = []
        for it in (r.json().get("results") or []):
            if it.get("previewUrl"):
                fb.append({
                    "title": it.get("trackName", "Sin título"),
                    "artist": it.get("artistName", ""),
                    "duration": 30,
                    "url": it.get("previewUrl", ""),
                    "source": "itunes",
                })
        return jsonify({"ok": True, "results": fb})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "results": []}), 502


@app.route("/api/media/search", methods=["GET"])
def media_search():
    q = (request.args.get("q") or "").strip()
    kind = (request.args.get("kind") or "image").strip().lower()
    try:
        offset = max(0, int(request.args.get("offset", "0") or 0))
    except Exception:
        offset = 0
    raw_kw = (request.args.get("raw_kw") or "").strip()
    if not q:
        return jsonify({"ok": True, "results": [], "next_offset": 0, "has_more": False})
    search_terms = raw_kw or q
    if not raw_kw:
        try:
            has_real = any(k and not k.startswith("API_KEY_") for k in rotator.keys)
            if has_real and len(q.split()) >= 2:
                ok_ai, ai_kw, _ = rotator.call_gemini(
                    f"Convierte esta búsqueda a 2-4 palabras clave cortas en inglés para buscar fotos/videos: {q}",
                    "Responde SOLO las palabras clave separadas por espacios, sin explicación."
                )
                if ok_ai and ai_kw and len(ai_kw) < 60:
                    search_terms = ai_kw.strip()
        except Exception:
            pass
    ftype = "video" if kind == "video" else "bitmap"
    out = []
    seen_urls = set()
    try:
        hdr = {"User-Agent": "EmisorRemotoMediaSearch/1.0 (https://emisor-control-remoto.onrender.com; contact@emisor.app)"}
        r = http_requests.get(
            "https://commons.wikimedia.org/w/api.php",
            params={
                "action": "query", "format": "json", "generator": "search",
                "gsrnamespace": 6, "gsrsearch": f"filetype:{ftype} {search_terms}",
                "gsrlimit": 40, "gsroffset": offset,
                "prop": "imageinfo", "iiprop": "url|mime", "iiurlwidth": 1280 if kind != "video" else 480,
            },
            headers=hdr, timeout=10,
        )
        pages = (r.json().get("query") or {}).get("pages") or {}
        for p in pages.values():
            ii = (p.get("imageinfo") or [{}])[0]
            orig_u = ii.get("url")
            th = ii.get("thumburl") or orig_u
            mm = str(ii.get("mime") or ("video/webm" if kind == "video" else "image/jpeg")).lower()
            if not orig_u:
                continue
            if kind != "video" and any(x in mm for x in ("svg", "pdf", "djvu", "tiff")):
                continue
            primary_u = th if (kind != "video" and th) else orig_u
            if primary_u in seen_urls:
                continue
            seen_urls.add(primary_u)
            out.append({
                "title": str(p.get("title", "")).replace("File:", ""),
                "thumb_url": th,
                "url": primary_u,
                "fallback_url": orig_u,
                "mime": "image/jpeg" if (kind != "video" and th) else mm,
                "kind": "video" if kind == "video" else "image",
            })
    except Exception:
        pass
    if kind != "video":
        try:
            ov_page = (offset // 40) + 1
            rov = http_requests.get(
                "https://api.openverse.org/v1/images/",
                params={"q": search_terms, "page_size": 20, "page": ov_page},
                headers={"User-Agent": "EmisorRemoto/1.0"},
                timeout=6,
            )
            if rov.status_code == 200:
                for it in (rov.json().get("results") or []):
                    u = it.get("url")
                    th = it.get("thumbnail") or u
                    if not u or u in seen_urls:
                        continue
                    seen_urls.add(u)
                    out.append({
                        "title": str(it.get("title") or "Foto")[:60],
                        "thumb_url": th,
                        "url": u,
                        "fallback_url": th,
                        "mime": "image/jpeg",
                        "kind": "image",
                    })
        except Exception:
            pass
    return jsonify({
        "ok": True,
        "results": out,
        "used_query": search_terms,
        "next_offset": offset + 40,
        "has_more": len(out) >= 12,
    })


UI_HTML = r"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Emisor Remoto — Panel de Control</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    --bg: #FFFCE8;
    --theme-glow-light: #FFF9D6;
    --theme-glow-dark: #172554;
    --bg-grad: radial-gradient(circle at top right, var(--theme-glow-light) 0%, #FFFCE8 54%, #FFFDF2 100%);
    --topbar-bg: rgba(255, 252, 232, 0.88);
    --surface: #FFFFFF;
    --surface-soft: #FAF8EE;
    --surface-hover: #F3EFE0;
    --border: #E8E1C5;
    --border-strong: #D5CCB0;
    --ink: #111827;
    --ink-2: #374151;
    --muted: #6B7280;
    --primary: #2563EB;
    --primary-hover: #1D4ED8;
    --primary-soft: #EFF6FF;
    --primary-ring: rgba(37, 99, 235, 0.22);
    --emerald: #059669;
    --emerald-hover: #047857;
    --emerald-soft: #ECFDF5;
    --emerald-ink: #065F46;
    --amber: #D97706;
    --amber-hover: #B45309;
    --amber-soft: #FFFBEB;
    --amber-border: #F59E0B;
    --danger: #DC2626;
    --danger-hover: #B91C1C;
    --danger-soft: #FEF2F2;
    --radius-lg: 20px;
    --radius-md: 13px;
    --radius-sm: 10px;
    --shadow-sm: 0 2px 8px rgba(17, 24, 39, 0.05);
    --shadow-md: 0 12px 30px rgba(17, 24, 39, 0.07);
  }
  html[data-theme="dark"] {
    --bg: #0B1120;
    --bg-grad: radial-gradient(circle at top right, var(--theme-glow-dark) 0%, #0B1120 50%, #070B14 100%);
    --topbar-bg: rgba(11, 17, 32, 0.88);
    --surface: #151F32;
    --surface-soft: #1E293B;
    --surface-hover: #283548;
    --border: #263449;
    --border-strong: #374963;
    --ink: #F8FAFC;
    --ink-2: #CBD5E1;
    --muted: #94A3B8;
    --primary: #3B82F6;
    --primary-hover: #2563EB;
    --primary-soft: rgba(59, 130, 246, 0.16);
    --primary-ring: rgba(59, 130, 246, 0.28);
    --emerald: #10B981;
    --emerald-hover: #059669;
    --emerald-soft: rgba(16, 185, 129, 0.16);
    --emerald-ink: #6EE7B7;
    --amber-soft: rgba(245, 158, 11, 0.14);
    --danger-soft: rgba(239, 68, 68, 0.16);
    --shadow-sm: 0 2px 10px rgba(0, 0, 0, 0.35);
    --shadow-md: 0 14px 34px rgba(0, 0, 0, 0.45);
  }
  input[type="range"], input[type="checkbox"] {
    accent-color: var(--primary);
  }
  .theme-swatch {
    width: 28px;
    height: 28px;
    border-radius: 50%;
    border: 2px solid var(--surface);
    box-shadow: 0 0 0 1px rgba(0,0,0,0.22);
    cursor: pointer;
    padding: 0;
    transition: transform .12s ease, box-shadow .12s ease;
    flex-shrink: 0;
  }
  .theme-swatch:hover { transform: scale(1.08); }
  .theme-swatch.active {
    box-shadow: 0 0 0 2.5px var(--ink);
    transform: scale(1.1);
  }
  #themeColorPopover {
    display: none;
    position: fixed;
    top: 64px;
    right: 16px;
    z-index: 9500;
    background: var(--surface);
    border: 1px solid var(--border-strong);
    border-radius: var(--radius-md);
    box-shadow: var(--shadow-md);
    padding: 12px 14px;
    width: 265px;
  }

  * { box-sizing: border-box; }

  html, body {
    margin: 0;
    padding: 0;
    overflow-x: hidden;
    max-width: 100vw;
    background: var(--bg-grad);
    color: var(--ink);
    font-family: 'Inter', system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif;
    -webkit-font-smoothing: antialiased;
    min-height: 100vh;
    transition: background .2s ease, color .2s ease;
  }

  /* Top Navigation Bar */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    background: var(--topbar-bg);
    backdrop-filter: blur(14px);
    -webkit-backdrop-filter: blur(14px);
    border-bottom: 1px solid var(--border);
  }
  .topbar-inner {
    max-width: 1320px;
    margin: 0 auto;
    padding: 12px 20px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 11px;
  }
  .brand-mark {
    width: 38px;
    height: 38px;
    border-radius: 11px;
    background: linear-gradient(135deg, var(--primary) 0%, var(--primary-hover) 100%);
    color: #FFFFFF;
    display: grid;
    place-items: center;
    box-shadow: 0 4px 12px var(--primary-ring);
    flex-shrink: 0;
  }
  .brand-title {
    font-size: 1.05rem;
    font-weight: 800;
    letter-spacing: -0.02em;
    color: var(--ink);
    line-height: 1.15;
  }
  .brand-sub {
    font-size: 0.76rem;
    color: var(--muted);
    font-weight: 500;
  }

  .top-controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px;
    flex: 1;
    justify-content: flex-end;
  }
  .field-inline {
    display: flex;
    align-items: center;
    background: var(--surface);
    border: 1px solid var(--border-strong);
    border-radius: var(--radius-sm);
    padding: 0 10px;
    height: 40px;
    gap: 6px;
    box-shadow: var(--shadow-sm);
    transition: border-color .15s, box-shadow .15s;
  }
  .field-inline:focus-within {
    border-color: var(--primary);
    box-shadow: 0 0 0 3px var(--primary-ring);
  }
  .field-inline label {
    font-size: 0.74rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--muted);
    white-space: nowrap;
  }
  .field-inline input, .field-inline select {
    border: none;
    outline: none;
    background: transparent;
    color: var(--ink);
    font-size: 0.88rem;
    font-weight: 600;
    font-family: inherit;
    min-width: 145px;
  }
  .icon-btn {
    border: none;
    background: transparent;
    color: var(--muted);
    cursor: pointer;
    padding: 4px;
    border-radius: 6px;
    display: grid;
    place-items: center;
    transition: background .15s, color .15s;
  }
  .icon-btn:hover { background: var(--surface-soft); color: var(--ink); }

  /* Status Pill */
  .status-pill {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    height: 40px;
    padding: 0 14px;
    border-radius: 999px;
    font-size: 0.82rem;
    font-weight: 700;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--ink-2);
    white-space: nowrap;
  }
  .status-pill.online {
    background: var(--emerald-soft);
    border-color: #A7F3D0;
    color: var(--emerald-ink);
  }
  .status-pill.offline {
    background: var(--danger-soft);
    border-color: #FECACA;
    color: #991B1B;
  }
  .status-pill.auth-err {
    background: var(--amber-soft);
    border-color: #FCD34D;
    color: #92400E;
  }
  .dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    background: #9CA3AF;
  }
  .online .dot {
    background: var(--emerald);
    box-shadow: 0 0 0 3px rgba(5, 150, 105, 0.22);
  }
  .offline .dot { background: var(--danger); }
  .auth-err .dot { background: var(--amber); }

  /* Main Layout */
  .container {
    max-width: 1320px;
    margin: 0 auto;
    padding: 20px;
    display: grid;
    grid-template-columns: minmax(0, 1.38fr) minmax(0, 1fr);
    gap: 18px;
    align-items: start;
  }
  .col {
    display: flex;
    flex-direction: column;
    gap: 18px;
    min-width: 0;
  }

  /* Cards */
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius-lg);
    padding: 18px 20px;
    box-shadow: var(--shadow-md);
  }
  .card-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 14px;
    flex-wrap: wrap;
  }
  .card-title-wrap {
    display: flex;
    align-items: center;
    gap: 9px;
  }
  .card-icon {
    width: 32px;
    height: 32px;
    border-radius: 9px;
    background: var(--surface-soft);
    border: 1px solid var(--border);
    color: var(--primary);
    display: grid;
    place-items: center;
    flex-shrink: 0;
  }
  .card h2 {
    margin: 0;
    font-size: 1rem;
    font-weight: 700;
    color: var(--ink);
    letter-spacing: -0.01em;
  }
  .card-sub {
    font-size: 0.78rem;
    color: var(--muted);
    margin: 2px 0 0;
  }

  /* Buttons & Inputs */
  .btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 7px;
    padding: 9px 14px;
    border-radius: var(--radius-sm);
    border: 1px solid transparent;
    font-family: inherit;
    font-size: 0.86rem;
    font-weight: 600;
    cursor: pointer;
    transition: transform .08s ease, background .15s ease, border-color .15s ease, box-shadow .15s ease;
    white-space: nowrap;
  }
  .btn:active { transform: translateY(1px); }
  .btn-primary { background: var(--primary); color: #FFF; }
  .btn-primary:hover { background: var(--primary-hover); }
  .btn-emerald { background: var(--emerald); color: #FFF; }
  .btn-emerald:hover { background: var(--emerald-hover); }
  .btn-amber { background: var(--amber); color: #FFF; }
  .btn-amber:hover { background: var(--amber-hover); }
  .btn-danger { background: var(--danger); color: #FFF; }
  .btn-danger:hover { background: var(--danger-hover); }
  .btn-soft {
    background: var(--surface-soft);
    color: var(--ink);
    border-color: var(--border-strong);
  }
  .btn-soft:hover { background: var(--surface-hover); }
  .btn-outline-danger {
    background: var(--danger-soft);
    color: #991B1B;
    border-color: #FECACA;
  }
  html[data-theme="dark"] .btn-outline-danger { color: #FCA5A5; border-color: rgba(239, 68, 68, 0.35); }
  .btn-outline-danger:hover { background: #FEE2E2; }
  html[data-theme="dark"] .btn-outline-danger:hover { background: rgba(239, 68, 68, 0.25); }
  .btn-sm { padding: 7px 11px; font-size: 0.8rem; }
  .btn-block { width: 100%; }

  .input {
    width: 100%;
    padding: 10px 13px;
    border-radius: var(--radius-sm);
    border: 1px solid var(--border-strong);
    background: var(--surface);
    color: var(--ink);
    font-family: inherit;
    font-size: 0.9rem;
    outline: none;
    transition: border-color .15s, box-shadow .15s;
  }
  .input:focus {
    border-color: var(--primary);
    box-shadow: 0 0 0 3px var(--primary-ring);
  }

  .row {
    display: flex;
    gap: 8px;
    flex-wrap: wrap;
    align-items: center;
  }
  .row-stretch > * { flex: 1; min-width: 110px; }

  /* Segmented Quality Selector */
  .seg {
    display: inline-flex;
    background: var(--surface-soft);
    border: 1px solid var(--border);
    border-radius: 9px;
    padding: 3px;
    gap: 2px;
  }
  .seg button {
    border: none;
    background: transparent;
    color: var(--ink-2);
    font-family: inherit;
    font-size: 0.76rem;
    font-weight: 600;
    padding: 5px 10px;
    border-radius: 7px;
    cursor: pointer;
    transition: background .15s, color .15s;
  }
  .seg button.active {
    background: var(--surface);
    color: var(--primary);
    box-shadow: var(--shadow-sm);
  }

  /* Live Screen Area */
  .off-placeholder {
    background: var(--surface-soft);
    border: 1.5px dashed var(--border-strong);
    border-radius: var(--radius-md);
    padding: 44px 20px;
    text-align: center;
    color: var(--ink-2);
  }
  .off-placeholder-icon {
    width: 52px;
    height: 52px;
    border-radius: 14px;
    background: var(--surface);
    border: 1px solid var(--border);
    color: var(--muted);
    display: inline-grid;
    place-items: center;
    margin-bottom: 12px;
  }
  .off-placeholder strong {
    display: block;
    font-size: 0.98rem;
    color: var(--ink);
    margin-bottom: 4px;
  }
  .off-placeholder span {
    font-size: 0.84rem;
    color: var(--muted);
  }

  #screenStage {
    position: relative;
    width: 100%;
    background: #0F172A;
    border-radius: var(--radius-md);
    overflow: hidden;
    touch-action: none;
    user-select: none;
    display: none;
    border: 1px solid #1E293B;
    cursor: crosshair;
  }
  #screenStage.readonly { cursor: default; }
  #screenStage.fs-mode {
    position: fixed !important;
    inset: 0 !important;
    z-index: 9999 !important;
    width: 100vw !important;
    height: 100vh !important;
    border-radius: 0 !important;
    border: none !important;
    background: #000 !important;
    display: flex !important;
    align-items: center;
    justify-content: center;
  }
  #screenStage.fs-mode #screenImg, #screenStage.fs-mode #screenCanvas {
    width: 100vw;
    height: 100vh;
    max-height: 100vh;
    object-fit: contain;
    background: #000;
  }
  .fs-exit-btn {
    position: absolute;
    top: 12px;
    right: 12px;
    z-index: 10;
    background: rgba(15, 23, 42, 0.82);
    color: #FFF;
    border: 1px solid rgba(255,255,255,0.22);
    border-radius: 999px;
    padding: 6px 13px;
    font-size: 0.78rem;
    font-weight: 700;
    cursor: pointer;
    display: none;
  }
  #screenStage.fs-mode .fs-exit-btn { display: inline-flex; }
  .editor-wrap {
    display: none;
    margin-top: 10px;
    padding: 12px;
    border-radius: var(--radius-md);
    background: var(--surface-soft);
    border: 1px solid var(--border-strong);
  }
  #photoCanvas {
    width: 100%;
    max-height: 280px;
    background: #111827;
    border-radius: 8px;
    display: block;
    touch-action: none;
    cursor: crosshair;
  }
  .color-dot {
    width: 24px;
    height: 24px;
    border-radius: 50%;
    border: 2px solid #FFF;
    box-shadow: 0 0 0 1px rgba(0,0,0,0.25);
    cursor: pointer;
    padding: 0;
  }
  .color-dot.active { box-shadow: 0 0 0 2.5px var(--primary); }
  #screenImg, #screenCanvas {
    width: 100%;
    display: block;
    min-height: 240px;
    max-height: 540px;
    object-fit: contain;
    background: #0F172A;
  }
  .stage-badge {
    position: absolute;
    top: 10px;
    left: 10px;
    background: rgba(15, 23, 42, 0.78);
    color: #F8FAFC;
    font-size: 0.72rem;
    font-weight: 700;
    padding: 4px 10px;
    border-radius: 999px;
    backdrop-filter: blur(6px);
    pointer-events: none;
  }
  .click-ripple {
    position: absolute;
    width: 22px;
    height: 22px;
    border-radius: 50%;
    border: 2px solid var(--primary);
    background: var(--primary-ring);
    transform: translate(-50%, -50%) scale(0.5);
    pointer-events: none;
    animation: rippleOut 0.45s ease-out forwards;
  }
  @keyframes rippleOut {
    to { transform: translate(-50%, -50%) scale(1.9); opacity: 0; }
  }

  #liveControls {
    display: none;
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px solid var(--border);
  }
  .key-strip {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-top: 10px;
  }
  .key-cap {
    padding: 6px 10px;
    border-radius: 8px;
    border: 1px solid var(--border-strong);
    background: var(--surface-soft);
    color: var(--ink);
    font-family: inherit;
    font-size: 0.78rem;
    font-weight: 600;
    cursor: pointer;
    transition: background .12s, border-color .12s;
  }
  .key-cap:hover { background: #EFEAD4; border-color: #C4B894; }

  /* System Details Grid */
  .grid-info {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 10px;
  }
  .kv {
    background: var(--surface-soft);
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
    padding: 11px 13px;
  }
  .kv-label {
    font-size: 0.72rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--muted);
    margin-bottom: 4px;
  }
  .kv-val {
    font-size: 0.9rem;
    font-weight: 700;
    color: var(--ink);
    word-break: break-word;
  }
  .kv-sub {
    font-size: 0.76rem;
    color: var(--muted);
    margin-top: 2px;
  }
  .meter {
    height: 6px;
    border-radius: 999px;
    background: #E5E7EB;
    margin-top: 7px;
    overflow: hidden;
  }
  .meter-fill {
    height: 100%;
    border-radius: 999px;
    background: var(--primary);
    transition: width .3s ease;
  }

  /* AI Chat */
  .chat-box {
    background: var(--surface-soft);
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
    padding: 12px;
    height: 240px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin-bottom: 10px;
  }
  .msg {
    max-width: 92%;
    padding: 9px 12px;
    border-radius: 12px;
    font-size: 0.86rem;
    line-height: 1.42;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .msg-user {
    align-self: flex-end;
    background: var(--primary);
    color: #FFFFFF;
    border-bottom-right-radius: 4px;
  }
  .msg-ai {
    align-self: flex-start;
    background: var(--surface);
    color: var(--ink);
    border: 1px solid var(--border);
    border-bottom-left-radius: 4px;
  }
  .msg-sys {
    align-self: center;
    background: var(--surface-hover);
    color: var(--ink-2);
    font-size: 0.78rem;
    font-weight: 600;
    padding: 5px 11px;
    border-radius: 999px;
  }
  .msg-err {
    align-self: flex-start;
    background: var(--danger-soft);
    color: #991B1B;
    border: 1px solid #FECACA;
  }
  .msg-meta {
    display: block;
    font-size: 0.7rem;
    font-weight: 700;
    opacity: 0.75;
    margin-bottom: 2px;
  }

  /* Dynamic Link Prompt */
  #promptInputBox {
    display: none;
    background: var(--amber-soft);
    border: 1.5px solid var(--amber-border);
    border-radius: var(--radius-md);
    padding: 12px;
    margin-bottom: 10px;
  }
  #promptInputBox label {
    display: block;
    font-size: 0.82rem;
    font-weight: 700;
    color: #92400E;
    margin-bottom: 6px;
  }

  /* Quick Chips */
  .chips {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-top: 8px;
  }
  .chip {
    background: var(--surface-soft);
    border: 1px solid var(--border);
    color: var(--ink-2);
    border-radius: 999px;
    padding: 5px 10px;
    font-size: 0.75rem;
    font-weight: 600;
    cursor: pointer;
    transition: background .15s, border-color .15s;
  }
  .chip:hover { background: #F1ECCF; border-color: var(--border-strong); color: var(--ink); }

  /* API Keys Details */
  details.keys-box {
    margin-top: 12px;
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
    background: var(--surface-soft);
    padding: 10px 12px;
  }
  details.keys-box summary {
    cursor: pointer;
    font-size: 0.84rem;
    font-weight: 700;
    color: var(--ink);
    list-style: none;
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  details.keys-box summary::-webkit-details-marker { display: none; }
  .key-row {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-top: 8px;
  }
  .key-badge {
    font-size: 0.7rem;
    font-weight: 700;
    padding: 3px 7px;
    border-radius: 6px;
    min-width: 58px;
    text-align: center;
  }
  .key-ok { background: var(--emerald-soft); color: var(--emerald-ink); }
  .key-cool { background: var(--amber-soft); color: #92400E; }

  /* Native Inputs & Controls */
  .toggle-tile {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    background: var(--surface-soft);
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
    padding: 11px 13px;
    margin-bottom: 8px;
  }
  .toggle-info strong {
    display: block;
    font-size: 0.88rem;
    color: var(--ink);
  }
  .toggle-info span {
    font-size: 0.76rem;
    color: var(--muted);
  }

  .section-label {
    font-size: 0.74rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
    margin: 14px 0 8px;
  }

  .power-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
  }

  .danger-zone {
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px dashed #FCA5A5;
  }

  /* Logs */
  .logs {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 0.78rem;
    line-height: 1.5;
    background: #111827;
    color: #E2E8F0;
    padding: 12px 14px;
    border-radius: var(--radius-md);
    max-height: 170px;
    overflow-y: auto;
    white-space: pre-wrap;
  }

  /* Control Hub & Scene Navigation */
  .hub-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(150px, 1fr));
    gap: 10px;
  }
  .hub-btn {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 5px;
    padding: 13px 12px;
    border-radius: var(--radius-md);
    border: 1px solid var(--border);
    background: var(--surface-soft);
    color: var(--ink);
    text-align: left;
    cursor: pointer;
    font-family: inherit;
    transition: transform .12s, background .15s, border-color .15s;
  }
  .hub-btn:hover { background: var(--surface-hover); border-color: var(--primary); }
  .hub-btn:active { transform: scale(0.98); }
  .hub-ico { font-size: 1.35rem; line-height: 1; }
  .hub-title { font-size: 0.86rem; font-weight: 700; color: var(--ink); line-height: 1.2; }
  .hub-sub { font-size: 0.72rem; color: var(--muted); line-height: 1.25; }
  .scene-bar {
    display: flex;
    align-items: center;
    gap: 10px;
    padding-bottom: 10px;
    margin-bottom: 12px;
    border-bottom: 1px solid var(--border);
  }
  .scene-bar h3 { margin: 0; font-size: 0.98rem; font-weight: 800; color: var(--ink); }
  .ctrl-scene { display: none; }
  #mediaSearchSceneModal {
    display: none;
    position: fixed;
    inset: 0;
    z-index: 9999;
    background: var(--bg);
    flex-direction: column;
  }

  /* Toast */
  .toast {
    position: fixed;
    bottom: 20px;
    right: 20px;
    background: #111827;
    color: #FFF;
    padding: 10px 16px;
    border-radius: 11px;
    font-size: 0.84rem;
    font-weight: 600;
    box-shadow: 0 10px 28px rgba(0, 0, 0, 0.22);
    opacity: 0;
    transform: translateY(10px);
    pointer-events: none;
    transition: opacity .2s ease, transform .2s ease;
    z-index: 90;
  }
  .toast.show { opacity: 1; transform: translateY(0); }

  @media (max-width: 980px) {
    .container { grid-template-columns: 1fr; padding: 14px; }
    .top-controls { justify-content: flex-start; }
  }
  @media (max-width: 600px) {
    .topbar-inner { padding: 10px 14px; }
    .field-inline { width: 100%; }
    .field-inline input, .field-inline select { flex: 1; }
    .status-pill { width: 100%; justify-content: center; }
    .card { padding: 15px; }
  }
</style>
</head>
<body>

<header class="topbar">
  <div class="topbar-inner">
    <div class="brand">
      <div class="brand-mark" aria-hidden="true">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="3" width="20" height="14" rx="2"/><path d="M8 21h8"/><path d="M12 17v4"/></svg>
      </div>
      <div>
        <div class="brand-title">Emisor Remoto</div>
        <div class="brand-sub">Control, pantalla en vivo e IA</div>
      </div>
    </div>

    <div class="top-controls">
      <div class="field-inline">
        <label for="devSel">Equipo</label>
        <select id="devSel" onchange="draw()">
          <option value="">Sin dispositivos</option>
        </select>
      </div>

      <div id="stateBadge" class="status-pill">
        <span class="dot"></span>
        <span>Esperando conexión...</span>
      </div>
      <button id="paletteBtn" class="icon-btn" type="button" onclick="toggleThemeColorPopover(event)" title="Cambiar color del tema" aria-label="Color del tema" style="width:40px; height:40px; background:var(--surface); border:1px solid var(--border-strong); border-radius:var(--radius-sm); box-shadow:var(--shadow-sm); font-size:1.05rem;">🎨</button>
      <button id="themeBtn" class="icon-btn" type="button" onclick="toggleThemeMode()" title="Cambiar modo claro/oscuro" aria-label="Modo claro u oscuro" style="width:40px; height:40px; background:var(--surface); border:1px solid var(--border-strong); border-radius:var(--radius-sm); box-shadow:var(--shadow-sm); font-size:1.05rem;">🌙</button>
      <button class="icon-btn" type="button" onclick="openSettingsModal()" title="Configuración, Token, Energía y Notificaciones" aria-label="Configuración" style="width:40px; height:40px; background:var(--surface); border:1px solid var(--border-strong); border-radius:var(--radius-sm); box-shadow:var(--shadow-sm);">
        <svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>
      </button>
    </div>
  </div>
</header>

<div id="themeColorPopover" onclick="event.stopPropagation()">
  <div class="row" style="justify-content:space-between; margin-bottom:8px;">
    <strong style="font-size:0.82rem;">🎨 Color del tema</strong>
    <span style="font-size:0.7rem; color:var(--muted);">Claro y Oscuro</span>
  </div>
  <div class="row" style="gap:7px; margin-bottom:10px; justify-content:space-between;">
    <button type="button" class="theme-swatch" data-accent="#2563EB" style="background:#2563EB;" title="Azul" onclick="applyAccentColor('#2563EB', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#7C3AED" style="background:#7C3AED;" title="Violeta" onclick="applyAccentColor('#7C3AED', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#DB2777" style="background:#DB2777;" title="Rosa" onclick="applyAccentColor('#DB2777', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#E11D48" style="background:#E11D48;" title="Carmesí" onclick="applyAccentColor('#E11D48', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#EA580C" style="background:#EA580C;" title="Naranja" onclick="applyAccentColor('#EA580C', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#059669" style="background:#059669;" title="Esmeralda" onclick="applyAccentColor('#059669', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#0891B2" style="background:#0891B2;" title="Turquesa" onclick="applyAccentColor('#0891B2', true)"></button>
    <button type="button" class="theme-swatch" data-accent="#CA8A04" style="background:#CA8A04;" title="Dorado" onclick="applyAccentColor('#CA8A04', true)"></button>
  </div>
  <div class="row" style="justify-content:space-between;">
    <label style="display:flex; align-items:center; gap:7px; font-size:0.78rem; font-weight:600; color:var(--ink-2); cursor:pointer;">
      <input type="color" id="topCustomAccentInp" value="#2563EB" oninput="applyAccentColor(this.value, true)" style="width:30px; height:28px; padding:0; border:none; background:none; cursor:pointer;">
      <span>Color libre</span>
    </label>
    <button class="btn btn-soft btn-sm" type="button" style="padding:4px 9px; font-size:0.74rem;" onclick="applyAccentColor('#2563EB', true)">Original</button>
  </div>
</div>

<main class="container">
  <!-- LEFT COLUMN: LIVE SCREEN & SYSTEM DETAILS -->
  <section class="col">
    <article class="card" data-tab="pantalla">
      <div class="card-head">
        <div class="card-title-wrap">
          <div class="card-icon">
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1"><rect x="2" y="3" width="20" height="14" rx="2"/><path d="M8 21h8"/><path d="M12 17v4"/></svg>
          </div>
          <div>
            <h2>Pantalla en tiempo real</h2>
            <p class="card-sub">Calidad máxima por defecto · Ajustable en ⚙ Configuración</p>
          </div>
        </div>
      </div>

      <div class="row" style="margin-bottom: 12px;">
        <button id="liveBtn" class="btn btn-emerald" type="button" onclick="toggleLiveView()">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><polygon points="5 3 19 12 5 21 5 3"/></svg>
          <span>Ver pantalla en tiempo real</span>
        </button>
        <button id="readOnlyBtn" class="btn btn-soft" type="button" onclick="toggleReadOnly()">
          Modo control: ACTIVO
        </button>
        <button id="fsBtn" class="btn btn-primary btn-sm" type="button" onclick="toggleFullScreenStage()">
          Pantalla completa
        </button>
      </div>

      <div id="liveOffBox" class="off-placeholder">
        <div class="off-placeholder-icon">
          <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9"><path d="M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94"/><path d="M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19"/><line x1="1" y1="1" x2="23" y2="23"/></svg>
        </div>
        <strong>Pantalla en vivo apagada</strong>
        <span id="liveHintText">Disponible solo en Red Local (LAN Directa) para transmisión instantánea sin retraso.</span>
      </div>

      <div id="screenStage">
        <span id="stageBadge" class="stage-badge">EN VIVO · DESLIZA=MOVER · TOQUE=IZQ · MANTENER=DER</span>
        <button type="button" class="fs-exit-btn" onclick="exitFullScreenStage(event)">Salir pantalla completa ✕</button>
        <canvas id="screenCanvas" style="display:none;"></canvas>
        <img id="screenImg" alt="Pantalla remota en vivo" draggable="false" decoding="sync">
      </div>

      <div id="liveControls">
        <div class="row">
          <input class="input" type="text" id="txt" style="flex:1;" placeholder="Escribir texto en la PC remota y presionar Enter..." onkeydown="if(event.key==='Enter'){sendTxt();}">
          <button class="btn btn-primary" type="button" onclick="sendTxt()">Enviar texto</button>
        </div>
        <div class="key-strip">
          <button class="key-cap" type="button" onclick="sendKey('enter')">Enter</button>
          <button class="key-cap" type="button" onclick="sendKey('esc')">Esc</button>
          <button class="key-cap" type="button" onclick="sendKey('tab')">Tab</button>
          <button class="key-cap" type="button" onclick="sendKey('backspace')">Borrar</button>
          <button class="key-cap" type="button" onclick="sendKey('space')">Espacio</button>
          <button class="key-cap" type="button" onclick="sendKey('win')">Win</button>
          <button class="key-cap" type="button" onclick="sendKey('up')">↑</button>
          <button class="key-cap" type="button" onclick="sendKey('down')">↓</button>
          <button class="key-cap" type="button" onclick="sendKey('left')">←</button>
          <button class="key-cap" type="button" onclick="sendKey('right')">→</button>
        </div>
      </div>

      <div style="margin-top:12px; padding-top:12px; border-top:1px solid var(--border);">
        <div class="row" style="justify-content:space-between; margin-bottom:6px;">
          <div class="section-label" style="margin:0;">Pad táctil relativo (estilo laptop)</div>
          <label style="font-size:0.75rem; color:var(--muted); font-weight:600;">Velocidad:
            <input type="range" id="padSens" min="0.8" max="3.5" step="0.2" value="1.8" style="vertical-align:middle; width:75px;">
          </label>
        </div>
        <div id="touchPad" style="height:130px; border-radius:12px; background:var(--surface-soft); border:1.5px dashed var(--border-strong); display:grid; place-items:center; text-align:center; padding:8px; color:var(--muted); font-size:0.8rem; font-weight:600; touch-action:none; user-select:none; cursor:crosshair;">
          Desliza desde cualquier punto para mover el cursor · 1 toque = Clic izq · Mantener = Clic der
        </div>
        <div class="row row-stretch" style="margin-top:8px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="padClick('left')">Clic izquierdo</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="padClick('right')">Clic derecho</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="padDoubleClick()">Doble clic</button>
        </div>
      </div>

      <div style="margin-top:12px; padding-top:12px; border-top:1px solid var(--border);">
        <div class="section-label" style="margin-top:0;">Escritorios virtuales de Windows</div>
        <div class="row row-stretch">
          <button class="btn btn-soft btn-sm" type="button" onclick="switchDesktop('prev')">← Anterior</button>
          <button class="btn btn-primary btn-sm" type="button" onclick="createDesktop()">+ Nuevo</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="switchDesktop('next')">Siguiente →</button>
        </div>
      </div>
    </article>

    <article class="card" data-tab="sistema">
      <div class="card-head">
        <div class="card-title-wrap">
          <div class="card-icon">
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1"><rect x="4" y="4" width="16" height="16" rx="2"/><rect x="9" y="9" width="6" height="6"/><path d="M9 1v3M15 1v3M9 20v3M15 20v3M20 9h3M20 14h3M1 9h3M1 14h3"/></svg>
          </div>
          <div>
            <h2>Detalles del sistema</h2>
            <p class="card-sub">Estado de hardware, red, batería y pantalla del receptor</p>
          </div>
        </div>
        <button class="btn btn-soft btn-sm" type="button" onclick="refreshDetails()">Actualizar</button>
      </div>
      <div class="grid-info" id="detailsGrid">
        <div class="kv"><div class="kv-label">Estado</div><div class="kv-val">Sin datos</div></div>
      </div>
      <div class="row" style="margin-top:12px; padding-top:12px; border-top:1px solid var(--border);">
        <input class="input" type="text" id="renameInp" style="flex:1;" placeholder="Nuevo nombre para este equipo..." onkeydown="if(event.key==='Enter'){renameDevice();}">
        <button class="btn btn-primary btn-sm" type="button" onclick="renameDevice()">Renombrar</button>
      </div>
    </article>

    <article class="card" data-tab="juegos">
      <div class="card-head" style="margin-bottom:10px;">
        <div class="card-title-wrap">
          <div class="card-icon" style="color: var(--primary);">🧩</div>
          <div>
            <h2>14 Juegos Didácticos y Castigos</h2>
            <p class="card-sub">Generación procedimental, El Intruso difícil (6 opciones) y castigos por errores</p>
          </div>
        </div>
      </div>
      <div style="padding:10px; border:1px solid var(--border); border-radius:10px; background:var(--surface-soft); margin-bottom:10px;">
        <div class="section-label" style="margin-top:0; margin-bottom:6px;">😈 Castigo si se equivoca en el juego</div>
        <div class="row" style="margin-bottom:6px;">
          <label style="flex:0.7; font-size:0.72rem; font-weight:600; color:var(--muted);">Cada N errores (0=OFF):
            <input type="number" id="gamePunishEveryInp" class="input" min="0" max="20" value="3">
          </label>
          <label style="flex:0.7; font-size:0.72rem; font-weight:600; color:var(--muted);">Duración (seg):
            <input type="number" id="gamePunishSecInp" class="input" min="5" max="300" value="30">
          </label>
        </div>
        <select id="gamePunishTypeSel" class="input" style="margin-bottom:6px;" onchange="document.getElementById('gamePunishAppInp').style.display=(this.value==='block_app'?'block':'none');">
          <option value="block_app">🚫 Bloquear app más reciente / específica por X seg</option>
          <option value="dvd_rain">🛸 Lluvia de DVDs evasivos en pantalla</option>
          <option value="drunk_mouse">🥴 Mouse borracho durante X seg</option>
          <option value="minimize_loop">📉 Minimizar todas sus ventanas cada 1.5s</option>
          <option value="alarm">🚨 Alarma sonora en la PC</option>
          <option value="invert_screen">🎨 Invertir colores de pantalla</option>
          <option value="none">Sin castigo</option>
        </select>
        <input class="input" type="text" id="gamePunishAppInp" placeholder="App a bloquear (vacío = detecta la más usada recientemente, ej: chrome.exe)">
      </div>
      <div class="power-grid" style="margin-bottom:10px;">
        <button class="btn btn-primary" type="button" onclick="startPcGame('random')">🎲 Aleatorio (14)</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('math')">Matemáticas</button>
        <button class="btn btn-emerald" type="button" onclick="startPcGame('sequence')">Secuencia Lógica</button>
        <button class="btn btn-amber" type="button" onclick="startPcGame('word')">Ordenar Palabra</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('memory')">Memoria Visual</button>
        <button class="btn btn-danger" type="button" onclick="startPcGame('intruder')">🕵 Intruso Difícil</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('riddle')">Acertijo</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('chain')">Cálculo 3 Pasos</button>
        <button class="btn btn-emerald" type="button" onclick="startPcGame('wordle_word')">🟩 Wordle Palabras</button>
        <button class="btn btn-amber" type="button" onclick="startPcGame('wordle_date')">📅 Wordle Fechas</button>
        <button class="btn btn-primary" type="button" onclick="startPcGame('stroop')">🎨 Trampa Colores</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('simon')">🟦 Simón 4×4</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('caesar')">🔐 Código César</button>
        <button class="btn btn-soft" type="button" onclick="startPcGame('visual_algebra')">⚡ Álgebra Símbolos</button>
        <button class="btn btn-amber" type="button" onclick="startPcGame('typing_rush')">⌨ Mecanografía</button>
      </div>
      <button class="btn btn-outline-danger btn-block" type="button" onclick="stopPcGame()">Quitar juego de la PC</button>
    </article>
  </section>

  <!-- RIGHT COLUMN: AI CHAT, INPUTS, CONTROL -->
  <section class="col">
    <article class="card" data-tab="ia">
      <div class="card-head">
        <div class="card-title-wrap">
          <div class="card-icon" style="color: var(--amber);">
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1"><path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3Z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/><line x1="12" y1="19" x2="12" y2="22"/></svg>
          </div>
          <div>
            <h2>Chat y Voz con IA</h2>
            <p class="card-sub">Rotación automática de 5 APIs de Google AI Studio</p>
          </div>
        </div>
      </div>

      <div class="chat-box" id="chatBox">
        <div class="msg msg-sys">Listo para recibir instrucciones por texto o voz</div>
      </div>

      <div id="promptInputBox">
        <label for="dynamicLinkInp">Pega el enlace y presiona Enter para abrirlo en la PC:</label>
        <div class="row">
          <input class="input" type="text" id="dynamicLinkInp" style="flex:1;" placeholder="https://..." onkeydown="if(event.key==='Enter'){submitDynamicLink();}">
          <button class="btn btn-amber" type="button" onclick="submitDynamicLink()">Abrir</button>
        </div>
      </div>

      <div class="row">
        <input class="input" type="text" id="aiPromptInp" style="flex:1;" placeholder="Ej: abre chrome con este link / busca clima / abre bloc de notas" onkeydown="if(event.key==='Enter'){sendAiPrompt();}">
        <button class="btn btn-primary" type="button" onclick="sendAiPrompt()">Enviar</button>
        <button class="btn btn-amber" type="button" id="voiceBtn" onclick="startVoiceInput()" title="Dictar por voz">
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3Z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/></svg>
          <span>Voz</span>
        </button>
      </div>

      <div class="row" style="margin-top:8px;">
        <input class="input" type="text" id="wakeWordInp" style="flex:1;" value="oye pc" placeholder="Palabra de activación (ej: oye pc)" oninput="saveWakeWord(this.value)">
        <button class="btn btn-soft btn-sm" type="button" id="wakeToggleBtn" onclick="toggleWakeWord()">👂 Escucha: OFF</button>
      </div>
      <div id="wakeStatusLbl" style="font-size:0.75rem; color:var(--muted); margin-top:4px;">Di tu palabra de activación + nombre de la PC + orden (ej: "Oye PC, en Laptop sube el volumen")</div>

      <div class="chips">
        <button class="chip" type="button" onclick="useChip('Abre Chrome con este link')">Abrir link en Chrome</button>
        <button class="chip" type="button" onclick="useChip('Abre Chrome y busca noticias de hoy')">Buscar en Chrome</button>
        <button class="chip" type="button" onclick="useChip('Abre calculadora')">Abrir Calculadora</button>
      </div>
    </article>

    <article class="card" data-tab="control" id="controlMasterCard">
      <div id="ctrlHubView">
        <div class="card-head">
          <div class="card-title-wrap">
            <div class="card-icon" style="color: var(--primary);">🎛</div>
            <div>
              <h2>Centro de Control</h2>
              <p class="card-sub">Elige un apartado para abrir su escena dedicada</p>
            </div>
          </div>
        </div>
        <div class="hub-grid">
          <button class="hub-btn" type="button" onclick="openControlScene('inputs')">
            <span class="hub-ico">🖱</span>
            <span class="hub-title">Entradas nativas</span>
            <span class="hub-sub">Bloquear mouse/teclado, invertir botones, mouse borracho y trampa</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('volbright')">
            <span class="hub-ico">🔊</span>
            <span class="hub-title">Volumen, Brillo y Pantalla PC</span>
            <span class="hub-sub">Sliders en vivo, monitor físico, invertir colores, disco y cálido</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('quick')">
            <span class="hub-ico">🛠</span>
            <span class="hub-title">Herramientas y Bromas</span>
            <span class="hub-sub">Portapapeles, voz TTS, alertas falsas, escritura fantasma y sonidos</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('apps')">
            <span class="hub-ico">📦</span>
            <span class="hub-title">Programas y Procesos</span>
            <span class="hub-sub">Abrir apps con iconos, ver abiertas, cerrar o bloquear por tiempo</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('media')">
            <span class="hub-ico">🖼</span>
            <span class="hub-title">Foto o Video en pantalla</span>
            <span class="hub-sub">Buscador infinito, galería, cámara, fondo de pantalla y susto</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('text')">
            <span class="hub-ico">💬</span>
            <span class="hub-title">Texto, DVD y Regresiva</span>
            <span class="hub-sub">Mensajes GIF, texto evasivo y acción al llegar a 00:00</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('music')">
            <span class="hub-ico">🎵</span>
            <span class="hub-title">Música y Playlist PC</span>
            <span class="hub-sub">Búsqueda rápida, comando puro, salto de segundos y volumen máx</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('audio')">
            <span class="hub-ico">🎙</span>
            <span class="hub-title">Audio, Voz IA y Cámara</span>
            <span class="hub-sub">Amplificador x10, efectos de voz, guardar con IA y cámara en vivo</span>
          </button>
          <button class="hub-btn" type="button" onclick="openControlScene('drive');loadDriveLibrary();">
            <span class="hub-ico">☁️</span>
            <span class="hub-title">Biblioteca Google Drive</span>
            <span class="hub-sub">Fotos, videos, audios IA y música sincronizada al instante</span>
          </button>
        </div>
      </div>

      <!-- ESCENA 1: ENTRADAS NATIVAS -->
      <div id="ctrlScene_inputs" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🖱 Entradas nativas y Cursor</h3>
        </div>
        <div class="toggle-tile">
          <div class="toggle-info"><strong>Mouse nativo de la PC</strong><span id="mouseNativeSub">Estado: habilitado</span></div>
          <button id="mouseNativeBtn" class="btn btn-soft btn-sm" type="button" onclick="toggleNativeMouse()">Bloquear</button>
        </div>
        <div class="toggle-tile">
          <div class="toggle-info"><strong>Teclado nativo de la PC</strong><span id="kbNativeSub">Estado: habilitado</span></div>
          <button id="kbNativeBtn" class="btn btn-soft btn-sm" type="button" onclick="toggleNativeKeyboard()">Bloquear</button>
        </div>
        <div class="section-label">😈 Travesuras con mouse nativo</div>
        <div class="power-grid">
          <button class="btn btn-soft btn-sm" id="swapMouseBtn" type="button" onclick="toggleSwapMouse()">⇄ Invertir clics mouse</button>
          <button class="btn btn-amber btn-sm" type="button" onclick="triggerDrunkMouse(15)">🥴 Mouse borracho (15s)</button>
          <button class="btn btn-danger btn-sm" type="button" onclick="triggerTrapCursor(12)">🪤 Encerrar cursor (12s)</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="releaseAllInputs()">🔓 Liberar todo</button>
        </div>
      </div>

      <!-- ESCENA 2: VOLUMEN, BRILLO Y PANTALLA -->
      <div id="ctrlScene_volbright" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🔊 Volumen, Brillo y Pantalla PC</h3>
        </div>
        <div class="section-label" style="margin-top:0;">Volumen del sistema</div>
        <div class="row" style="margin-bottom:8px;">
          <input type="range" id="volRange" min="0" max="100" value="60" style="flex:1;" oninput="onVolSlider(this.value)" onchange="sendVolLevel(this.value)">
          <span id="volValLbl" style="font-size:0.82rem; font-weight:700; min-width:38px; text-align:right;">60%</span>
          <button class="btn btn-soft btn-sm" type="button" onclick="sendVol('mute')">Silenciar</button>
        </div>
        <div class="section-label">Brillo de pantalla (en vivo)</div>
        <div class="row" style="margin-bottom:10px;">
          <input type="range" id="brightRange" min="10" max="100" value="70" style="flex:1;" oninput="onBrightSlider(this.value)" onchange="sendBrightness(this.value)">
          <span id="brightValLbl" style="font-size:0.82rem; font-weight:700; min-width:38px; text-align:right;">70%</span>
        </div>
        <div class="section-label">Monitor físico</div>
        <div class="row row-stretch" style="margin-bottom:10px;">
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="setMonitorPower(false)">Apagar pantalla PC</button>
          <button class="btn btn-emerald btn-sm" type="button" onclick="setMonitorPower(true)">Encender pantalla PC</button>
        </div>
        <div class="section-label">🎨 Efectos visuales de pantalla</div>
        <div class="power-grid">
          <button class="btn btn-amber btn-sm" type="button" onclick="setScreenFx('warm', 0)">🌙 Modo lectura cálido</button>
          <button class="btn btn-danger btn-sm" type="button" onclick="setScreenFx('invert', 15)">Invertir colores (15s)</button>
          <button class="btn btn-primary btn-sm" type="button" onclick="setScreenFx('disco', 10)">🪩 Modo Disco (10s)</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="setScreenFx('normal', 0)">Restaurar colores</button>
        </div>
      </div>

      <!-- ESCENA 3: HERRAMIENTAS Y BROMAS -->
      <div id="ctrlScene_quick" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🛠 Control Rápido, Herramientas y Bromas</h3>
        </div>
        <div class="section-label" style="margin-top:0;">Multimedia global</div>
        <div class="row row-stretch" style="margin-bottom:10px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="quickCtrl('media_prev')">⏮ Anterior</button>
          <button class="btn btn-primary btn-sm" type="button" onclick="quickCtrl('media_play_pause')">⏯ Play / Pausa</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="quickCtrl('media_next')">Siguiente ⏭</button>
        </div>
        <div class="section-label">Acciones útiles de Windows</div>
        <div class="power-grid" style="margin-bottom:10px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="quickCtrl('show_desktop')">Mostrar escritorio</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="quickCtrl('task_manager')">Admin. de tareas</button>
          <button class="btn btn-emerald btn-sm" type="button" onclick="quickCtrl('memreduct')">Liberar RAM</button>
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="if(confirm('¿Cerrar ventana activa (Alt+F4)?')) quickCtrl('close_window')">Cerrar (Alt+F4)</button>
        </div>
        <div class="section-label">Portapapeles bidireccional</div>
        <div class="row" style="margin-bottom:6px;">
          <input class="input" type="text" id="clipInp" style="flex:1;" placeholder="Texto o link para copiar en la PC..." onkeydown="if(event.key==='Enter'){sendClipboard();}">
          <button class="btn btn-emerald btn-sm" type="button" onclick="sendClipboard()">Copiar en PC</button>
        </div>
        <div class="row" style="margin-bottom:10px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="readPcClipboard()">📋 Leer portapapeles PC</button>
          <span id="pcClipResult" style="font-size:0.75rem; color:var(--muted); flex:1; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">Sin leer aún</span>
        </div>
        <div class="section-label">🗣 Voz TTS / Escritura Fantasma / Alerta Falsa</div>
        <div class="row" style="margin-bottom:6px;">
          <input class="input" type="text" id="ttsOrGhostInp" style="flex:1;" placeholder="Frase para hablar en voz alta, escribir o error falso...">
          <button class="btn btn-primary btn-sm" type="button" onclick="speakTts()">🗣 Hablar</button>
          <button class="btn btn-amber btn-sm" type="button" onclick="sendGhostType()">👻 Escribir</button>
        </div>
        <div class="power-grid" style="margin-bottom:6px;">
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="sendFakeError()">⚠ Error Windows falso</button>
          <button class="btn btn-amber btn-sm" type="button" onclick="triggerMinimizeLoop(15)">📉 Minimizar todo (15s)</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="triggerCapsParty(12)">🔠 Fiesta CapsLock (12s)</button>
          <button class="btn btn-danger btn-sm" type="button" onclick="playAnnoySound('siren')">🚨 Sirena / Pitidos</button>
        </div>
      </div>

      <!-- ESCENA 4: PROGRAMAS Y PROCESOS -->
      <div id="ctrlScene_apps" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>📦 Programas y Procesos en PC</h3>
        </div>
        <div class="row row-stretch" style="margin-bottom:8px;">
          <button class="btn btn-primary btn-sm" type="button" onclick="loadPcApps()">Cargar apps instaladas</button>
          <button class="btn btn-amber btn-sm" type="button" onclick="loadRunningApps()">👁 Ver abiertas ahora</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="unblockAllApps()">🔓 Desbloquear apps</button>
        </div>
        <div id="runningAppsWrap" style="display:none; margin-bottom:10px; padding:8px; border:1px solid var(--border); border-radius:10px; background:var(--surface-soft);">
          <div class="section-label" style="margin-top:0;">Ventanas abiertas ahora (Cerrar o Bloquear 60s)</div>
          <div id="runningAppsList" style="display:flex; flex-direction:column; gap:5px; max-height:170px; overflow-y:auto;"></div>
        </div>
        <input class="input" type="text" id="appsSearchInp" placeholder="Filtrar programas instalados..." oninput="renderPcApps()" style="margin-bottom:10px;">
        <div id="pcAppsGrid" style="display:grid; grid-template-columns:repeat(auto-fill, minmax(92px, 1fr)); gap:8px; max-height:300px; overflow-y:auto;">
          <div class="kv" style="grid-column:1/-1;"><div class="kv-sub">Pulsa "Cargar apps instaladas" para listar los programas de la PC con sus iconos.</div></div>
        </div>
      </div>

      <!-- ESCENA 5: FOTO O VIDEO EN PANTALLA -->
      <div id="ctrlScene_media" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🖼 Foto o Video en pantalla</h3>
        </div>
        <div class="row" style="margin-bottom:8px;">
          <button class="btn btn-primary btn-block" type="button" onclick="openMediaSearchScene('main')">🔍 Buscar Fotos o Videos en Internet (Pantalla completa)</button>
        </div>
        <div class="row">
          <input class="input" type="text" id="mediaUrlInp" style="flex:1;" placeholder="https://... (pegar enlace directo o de Drive)" onkeydown="if(event.key==='Enter'){showMedia();}">
          <button class="btn btn-primary btn-sm" type="button" onclick="showMedia()">Mostrar</button>
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="hideMedia()">Cerrar PC</button>
        </div>
        <div class="row" style="margin-top:8px;">
          <input type="file" id="mediaFileInp" accept="image/*,video/*" multiple style="display:none;" onchange="uploadMediaFile(this)">
          <input type="file" id="mediaCapInp" accept="image/*,video/*" capture="environment" style="display:none;" onchange="uploadMediaFile(this)">
          <button class="btn btn-emerald" style="flex:1;" type="button" onclick="mediaTargetContext='main';document.getElementById('mediaFileInp').click()">Galería (varias)</button>
          <button class="btn btn-amber" style="flex:1;" type="button" onclick="mediaTargetContext='main';document.getElementById('mediaCapInp').click()">Tomar foto / video</button>
        </div>

        <div id="mediaQueueWrap" class="editor-wrap" style="margin-top:10px;">
          <div class="row" style="justify-content:space-between; margin-bottom:6px;">
            <strong style="font-size:0.84rem;">Cola para mostrar (<span id="mqCountLbl">0</span>)</strong>
            <button class="btn btn-outline-danger btn-sm" type="button" onclick="clearMediaQueue()">Vaciar cola</button>
          </div>
          <div id="mediaQueueList" style="display:flex; flex-direction:column; gap:5px; max-height:150px; overflow-y:auto; margin-bottom:8px;"></div>
          <div class="row" style="margin-bottom:6px;">
            <select id="mqModeSel" class="input" style="flex:1.2;">
              <option value="desktop_widget">Widget en escritorio (debajo)</option>
              <option value="fullscreen_timed">Pantalla completa destacada</option>
            </select>
            <input type="number" id="mqSecInp" class="input" style="flex:0.6; min-width:85px;" min="1" max="300" value="5" title="Segundos por foto">
          </div>
          <div class="toggle-tile" style="margin-bottom:8px; padding:8px 10px;">
            <div class="toggle-info"><strong>🔁 Repetir cola en bucle</strong><span>Si está desactivado dará una sola vuelta y cerrará</span></div>
            <input type="checkbox" id="mqLoopChk" style="width:20px; height:20px;">
          </div>
          <button class="btn btn-primary btn-block" style="margin-bottom:6px;" type="button" onclick="sendMediaQueueToPc()">▶ Enviar cola y mostrar en PC</button>
          <div class="power-grid">
            <button class="btn btn-emerald btn-sm" type="button" onclick="saveFirstMediaToDrive()">☁️ Guardar 1º en Drive</button>
            <button class="btn btn-soft btn-sm" type="button" onclick="setFirstMediaAsWallpaper()">🖼 Fondo de pantalla</button>
            <button class="btn btn-danger btn-sm" type="button" onclick="triggerFlashScare()">⚡ Sustazo flash (2s)</button>
            <button class="btn btn-soft btn-sm" type="button" onclick="cmd({type:'restore_wallpaper'});showToast('Fondo restaurado')">Restaurar fondo</button>
          </div>
        </div>

        <div id="photoEditorWrap" class="editor-wrap">
          <div class="row" style="justify-content:space-between; margin-bottom:8px;">
            <div class="seg">
              <button type="button" id="toolDrawBtn" class="active" onclick="setEditorTool('draw')">Lápiz</button>
              <button type="button" id="toolEraseBtn" onclick="setEditorTool('erase')">Borrador</button>
              <button type="button" id="toolCropBtn" onclick="setEditorTool('crop')">Recortar</button>
            </div>
            <button type="button" class="btn btn-soft btn-sm" onclick="undoCanvasDraw()">↶ Deshacer</button>
          </div>
          <div class="row" style="gap:5px; margin-bottom:8px;">
            <button type="button" class="color-dot active" style="background:#EF4444;" onclick="setBrushColor('#EF4444', this)"></button>
            <button type="button" class="color-dot" style="background:#2563EB;" onclick="setBrushColor('#2563EB', this)"></button>
            <button type="button" class="color-dot" style="background:#10B981;" onclick="setBrushColor('#10B981', this)"></button>
            <button type="button" class="color-dot" style="background:#F59E0B;" onclick="setBrushColor('#F59E0B', this)"></button>
            <button type="button" class="color-dot" style="background:#FFFFFF;" onclick="setBrushColor('#FFFFFF', this)"></button>
            <button type="button" class="color-dot" style="background:#111827;" onclick="setBrushColor('#111827', this)"></button>
            <label style="font-size:0.76rem; color:var(--ink-2); font-weight:600; margin-left:auto;">Grosor:
              <input type="range" id="brushSizeInp" min="2" max="26" value="6" style="width:65px; vertical-align:middle;">
            </label>
          </div>
          <canvas id="photoCanvas" width="640" height="360"></canvas>
          <div class="row" style="margin-top:8px;">
            <button class="btn btn-amber btn-sm" type="button" id="applyCropBtn" style="display:none;" onclick="applyCanvasCrop()">Aplicar recorte</button>
            <button class="btn btn-soft btn-sm" type="button" onclick="resetEditorImage()">Restaurar original</button>
          </div>
          <div class="row" style="margin-top:8px;">
            <select id="widgetModeSel" class="input" style="flex:1.3;">
              <option value="desktop_widget">Widget en escritorio (debajo de ventanas)</option>
              <option value="fullscreen_timed">Pantalla completa destacada</option>
            </select>
            <input type="number" id="widgetDurationInp" class="input" style="flex:0.7; min-width:95px;" min="0" max="3600" value="0" placeholder="Seg (0=fijo)" title="0 = hasta cerrar desde emisor">
          </div>
          <div style="font-size:0.73rem; color:var(--muted); margin-top:4px;">Segundos: <b>0</b> = queda visible hasta que pulses "Cerrar en PC".</div>
          <div class="row" style="margin-top:8px;">
            <button class="btn btn-primary" style="flex:1;" type="button" onclick="sendEditedPhoto()">Enviar foto a la PC</button>
            <button class="btn btn-soft" type="button" onclick="closePhotoEditor()">Cancelar</button>
          </div>
        </div>

        <div id="videoConfigWrap" class="editor-wrap">
          <div style="font-size:0.84rem; font-weight:700; margin-bottom:6px;" id="videoFileLabel">Video seleccionado</div>
          <div class="row">
            <label style="flex:1; font-size:0.76rem; font-weight:600;">Iniciar en segundo:
              <input type="number" id="vidStartInp" class="input" min="0" value="0">
            </label>
            <label style="flex:1; font-size:0.76rem; font-weight:600;">Duración (0=todo):
              <input type="number" id="vidDurInp" class="input" min="0" value="0">
            </label>
          </div>
          <select id="vidModeSel" class="input" style="margin-top:8px;">
            <option value="desktop_widget">Widget en escritorio (debajo de ventanas)</option>
            <option value="fullscreen_timed">Pantalla completa destacada</option>
          </select>
          <div class="row" style="margin-top:8px;">
            <button class="btn btn-primary" style="flex:1;" type="button" onclick="sendSelectedVideo()">Enviar video a la PC</button>
            <button class="btn btn-soft" type="button" onclick="closeVideoConfig()">Cancelar</button>
          </div>
        </div>
      </div>

      <!-- ESCENA 6: TEXTO FLOTANTE Y DVD -->
      <div id="ctrlScene_text" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>💬 Texto flotante, DVD y Regresiva</h3>
        </div>
        <input class="input" type="text" id="floatTextInp" placeholder="Texto principal (o varios frames separados por | como GIF)..." onkeydown="if(event.key==='Enter'){sendFloatingText('box');}">
        <textarea class="input" id="floatTextFrames" rows="2" style="margin-top:6px; resize:vertical;" placeholder="Opcional: múltiples frases tipo GIF (una por línea o separadas por |)"></textarea>
        <div class="row" style="margin-top:8px;">
          <label style="flex:0.7; min-width:85px; font-size:0.72rem; font-weight:600; color:var(--muted);">Duración (0=fijo):
            <input type="number" id="floatTextDur" class="input" min="0" value="0" placeholder="0">
          </label>
          <label style="flex:0.7; min-width:85px; font-size:0.72rem; font-weight:600; color:var(--muted);">Cuenta regresiva (s):
            <input type="number" id="floatTextCd" class="input" min="0" value="0" placeholder="0">
          </label>
          <label style="flex:0.6; min-width:75px; font-size:0.72rem; font-weight:600; color:var(--muted);">ms/frame:
            <input type="number" id="floatTextFrameMs" class="input" min="150" max="6000" step="100" value="800">
          </label>
          <label style="flex:0.6; min-width:75px; font-size:0.72rem; font-weight:600; color:var(--muted);">Cantidad:
            <input type="number" id="floatTextCount" class="input" min="1" max="100" value="1">
          </label>
        </div>
        <div class="toggle-tile" style="margin-top:8px; margin-bottom:0; padding:9px 12px;">
          <div class="toggle-info"><strong>Duplicación (1 → 2 → 4...)</strong><span>Al cerrar cada ventana o tocar DVD se duplican hasta el límite de ⚙</span></div>
          <input type="checkbox" id="floatTextDupChk" style="width:20px; height:20px;">
        </div>
        <div class="toggle-tile" style="margin-top:6px; margin-bottom:0; padding:9px 12px;">
          <div class="toggle-info"><strong>🏃 Modo evasivo (huye del cursor)</strong><span>La ventana o DVD salta a otro lugar si intenta cerrarlo</span></div>
          <input type="checkbox" id="floatTextEvasiveChk" style="width:20px; height:20px;">
        </div>
        <div style="margin-top:8px; padding:10px; border:1px solid var(--border); border-radius:10px; background:var(--surface-soft);">
          <div class="section-label" style="margin-top:0; margin-bottom:6px;">Acción al llegar la cuenta regresiva a 0</div>
          <select id="floatTextOnZeroSel" class="input" onchange="updateZeroActionFields()">
            <option value="none">Ninguna (quedarse en 00:00)</option>
            <option value="close">Cerrar el texto / DVD</option>
            <option value="game">🧩 Lanzar un juego didáctico</option>
            <option value="music">🎵 Reproducir una canción en la PC</option>
            <option value="media_queue">🖼 Mostrar foto / video en pantalla</option>
            <option value="audio_note">🔊 Reproducir última nota de audio</option>
            <option value="open_url">🌐 Abrir un enlace en la PC</option>
            <option value="lock_pc">🔒 Bloquear la PC</option>
            <option value="sleep">💤 Suspender la PC</option>
            <option value="restart">🔄 Reiniciar la PC</option>
            <option value="shutdown">⏻ Apagar la PC</option>
          </select>
          <div id="zeroGameWrap" style="display:none; margin-top:6px;">
            <select id="floatTextZeroGameSel" class="input">
              <option value="random">🎲 Juego aleatorio (14)</option>
              <option value="wordle_word">🟩 Wordle Palabras</option>
              <option value="wordle_date">📅 Wordle Fechas</option>
              <option value="intruder">🕵 El Intruso Difícil</option>
              <option value="stroop">🎨 Trampa de Colores</option>
              <option value="simon">🟦 Simón 4×4</option>
              <option value="caesar">🔐 Código César</option>
              <option value="visual_algebra">⚡ Álgebra de Símbolos</option>
              <option value="typing_rush">⌨ Mecanografía</option>
              <option value="math">Matemáticas</option>
              <option value="sequence">Secuencia Lógica</option>
              <option value="word">Ordenar Palabra</option>
              <option value="memory">Memoria Visual</option>
              <option value="riddle">Acertijo</option>
              <option value="chain">Cálculo 3 Pasos</option>
            </select>
          </div>
          <div id="zeroMusicWrap" style="display:none; margin-top:6px;">
            <input class="input" type="text" id="floatTextZeroMusicInp" placeholder="Nombre de la canción o artista a reproducir...">
          </div>
          <div id="zeroMediaWrap" style="display:none; margin-top:6px;">
            <select id="floatTextZeroMediaMode" class="input" style="margin-bottom:6px;">
              <option value="fullscreen_timed">Pantalla completa</option>
              <option value="desktop_widget">Widget en escritorio</option>
            </select>
            <div class="power-grid" style="margin-bottom:6px;">
              <button class="btn btn-primary btn-sm" type="button" onclick="openMediaSearchScene('zero')">🔍 Buscar Internet</button>
              <button class="btn btn-emerald btn-sm" type="button" onclick="mediaTargetContext='zero';document.getElementById('mediaFileInp').click()">🖼 Galería</button>
              <button class="btn btn-amber btn-sm" type="button" onclick="mediaTargetContext='zero';document.getElementById('mediaCapInp').click()">📷 Cámara / Grabar</button>
              <button class="btn btn-soft btn-sm" type="button" onclick="openControlScene('drive');loadDriveLibrary();">☁️ De Drive</button>
            </div>
            <div id="zeroMediaSelectedList" style="font-size:0.74rem; color:var(--muted); margin-bottom:6px;">Ninguna foto/video elegido (usará cola actual si tiene).</div>
            <input class="input" type="text" id="floatTextZeroMediaUrl" placeholder="O pega una URL directa opcional...">
          </div>
          <div id="zeroUrlWrap" style="display:none; margin-top:6px;">
            <input class="input" type="text" id="floatTextZeroUrlInp" placeholder="https://...">
          </div>
        </div>
        <div class="row" style="margin-top:8px;">
          <button class="btn btn-primary btn-sm" style="flex:1;" type="button" onclick="sendFloatingText('box')">Ventana pequeña</button>
          <button class="btn btn-amber btn-sm" style="flex:1;" type="button" onclick="sendFloatingText('dvd')">Rebotar (DVD)</button>
        </div>
        <button class="btn btn-outline-danger btn-sm btn-block" style="margin-top:8px;" type="button" onclick="hideFloatingText()">Cerrar texto en PC</button>
      </div>

      <!-- ESCENA 7: MÚSICA Y PLAYLIST -->
      <div id="ctrlScene_music" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🎵 Música y Playlist en PC (Comando instantáneo)</h3>
        </div>
        <div class="row" style="margin-bottom:8px;">
          <input class="input" type="text" id="musicSearchInp" style="flex:1;" placeholder="Buscar canción completa, artista..." onkeydown="if(event.key==='Enter'){searchMusic();}">
          <button class="btn btn-primary btn-sm" type="button" onclick="searchMusic()">Buscar</button>
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="stopPcMusic()">Detener</button>
        </div>
        <div class="row row-stretch" style="margin-bottom:8px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="prevPcMusic()">⏮ Ant</button>
          <button id="musicRepeatBtn" class="btn btn-soft btn-sm" type="button" onclick="cycleMusicRepeat()">🔁 Repetir: OFF</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="pausePcMusic()">⏹ Pausar</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="nextPcMusic()">⏭ Sig</button>
        </div>
        <div class="row" style="margin-bottom:8px; align-items:center;">
          <label style="font-size:0.74rem; font-weight:600; color:var(--muted); white-space:nowrap;">Iniciar (seg):</label>
          <input type="number" id="musicStartSecInp" class="input" min="0" value="0" style="width:70px;" placeholder="0">
          <input type="range" id="musicSeekRange" min="0" max="300" step="1" value="0" style="flex:1;" oninput="onMusicSeekSlide(this.value)" onchange="seekPcMusic(this.value)">
          <span id="musicSeekLbl" style="font-size:0.74rem; font-weight:700; min-width:42px; text-align:right;">0:00</span>
        </div>
        <div class="toggle-tile" style="margin-bottom:6px; padding:8px 10px;">
          <div class="toggle-info"><strong>Guardar música en caché oculta PC</strong><span>Descarga copia local permanente al sonar</span></div>
          <input type="checkbox" id="keepMusicCacheChk" style="width:20px; height:20px;">
        </div>
        <div class="toggle-tile" style="margin-bottom:8px; padding:8px 10px;">
          <div class="toggle-info"><strong>🔊 Subir volumen PC al máximo al sonar</strong><span>Aplica boost automático al enviar la canción</span></div>
          <input type="checkbox" id="musicMaxVolChk" style="width:20px; height:20px;">
        </div>
        <audio id="phoneMusicPreview" controls style="width:100%; margin-bottom:8px; display:none;"></audio>
        <div id="musicResultsBox" style="display:flex; flex-direction:column; gap:6px; max-height:220px; overflow-y:auto; margin-bottom:8px;"></div>
        <div class="section-label">Playlist (<span id="plCountLbl">0</span>)</div>
        <div id="musicPlaylistBox" style="display:flex; flex-direction:column; gap:5px; max-height:130px; overflow-y:auto; margin-bottom:6px;"></div>
        <button class="btn btn-emerald btn-sm btn-block" type="button" onclick="playMusicPlaylist()">Reproducir Playlist en PC</button>
      </div>

      <!-- ESCENA 8: AUDIO, VOZ IA Y CÁMARA -->
      <div id="ctrlScene_audio" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>🎙 Audio, Voz IA y Cámara → PC</h3>
        </div>
        <div class="section-label" style="margin-top:0;">Amplificador general de volumen PC y audio (hasta x10)</div>
        <div class="row" style="margin-bottom:10px;">
          <input type="range" id="audioGainRange" min="100" max="1000" step="50" value="100" style="flex:1;" oninput="setAudioGain(this.value, true)">
          <span id="audioGainLbl" style="font-size:0.82rem; font-weight:700; min-width:86px; text-align:right;">100% (1.0x)</span>
        </div>
        <canvas id="audioWaveCanvas" width="320" height="44" style="width:100%; height:44px; border-radius:9px; background:#0F172A; display:block; margin-bottom:10px;"></canvas>

        <div class="section-label">Efecto de voz al reproducir nota</div>
        <select id="audioVoiceFxSel" class="input" style="margin-bottom:8px;">
          <option value="normal">🎙 Voz normal (calidad original)</option>
          <option value="chipmunk">🐿 Voz aguda (Ardilla)</option>
          <option value="monster">👹 Voz grave (Monstruo)</option>
          <option value="echo">🏔 Con eco de cueva</option>
        </select>

        <button id="saveAudioDriveAiBtn" class="btn btn-soft btn-sm btn-block" style="margin-bottom:8px;" type="button" onclick="toggleAudioDriveAi()">✨ Guardar próximo audio en Biblioteca Drive con nombre IA: OFF</button>

        <div class="section-label">Nota de audio (LAN y Nube)</div>
        <div class="row">
          <button id="recAudioBtn" class="btn btn-primary btn-sm" style="flex:1;" type="button" onclick="toggleAudioRecord()">Grabar audio</button>
          <button id="sendRecAudioBtn" class="btn btn-emerald btn-sm" style="flex:1; display:none;" type="button" onclick="sendRecordedAudio()">Enviar a la PC</button>
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="stopAudioNoteOnPc()">⏹ Detener</button>
        </div>
        <div class="toggle-tile" style="margin-top:8px; margin-bottom:0; padding:8px 10px;">
          <div class="toggle-info"><strong>🔁 Repetir nota de audio en bucle</strong><span>Sigue sonando incluso tras reinicio hasta detenerlo</span></div>
          <input type="checkbox" id="audioLoopChk" style="width:20px; height:20px;">
        </div>
        <audio id="audioPreviewPlayer" controls style="width:100%; margin-top:8px; display:none;"></audio>

        <div class="section-label">Transmisión en tiempo real hacia la PC</div>
        <div class="row" style="margin-bottom:6px;">
          <select id="liveCamModeSel" class="input" style="flex:1;">
            <option value="desktop_widget">Cámara en widget (esquina)</option>
            <option value="fullscreen_timed">Cámara en pantalla completa</option>
          </select>
        </div>
        <div class="row row-stretch">
          <button id="phoneCamBtn" class="btn btn-amber btn-sm" type="button" onclick="togglePhoneCamLive()">Cámara en vivo (LAN): OFF</button>
          <button id="flipCamBtn" class="btn btn-soft btn-sm" type="button" onclick="flipPhoneCam()">Cambiar cámara</button>
          <button id="phoneMicBtn" class="btn btn-soft btn-sm" type="button" onclick="togglePhoneAudioLive()">Audio en vivo: OFF</button>
        </div>
        <video id="localCamPreview" autoplay muted playsinline style="width:100%; max-height:170px; margin-top:8px; border-radius:10px; background:#0F172A; display:none; object-fit:cover;"></video>
      </div>

      <!-- ESCENA 9: BIBLIOTECA GOOGLE DRIVE -->
      <div id="ctrlScene_drive" class="ctrl-scene">
        <div class="scene-bar">
          <button class="btn btn-soft btn-sm" type="button" onclick="resetControlHub()">← Volver</button>
          <h3>☁️ Biblioteca Google Drive</h3>
        </div>
        <div class="row row-stretch" style="margin-bottom:8px;">
          <button class="btn btn-primary btn-sm" type="button" onclick="loadDriveLibrary()">🔄 Actualizar lista</button>
          <a id="openDriveFolderBtn" class="btn btn-emerald btn-sm" href="https://drive.google.com/drive/folders/10MfTpojXGcx8KBiU0-VDnOh92mflf64R" target="_blank" style="text-decoration:none;">📂 Abrir Drive</a>
          <button class="btn btn-amber btn-sm" type="button" onclick="document.getElementById('driveDirectFileInp').click()">⬆ Subir archivo</button>
        </div>
        <input type="file" id="driveDirectFileInp" accept="image/*,video/*,audio/*" style="display:none;" onchange="uploadFileDirectlyToDrive(this)">
        <div class="seg" style="width:100%; margin-bottom:8px;">
          <button type="button" class="active" id="libFiltAll" style="flex:1;" onclick="setLibFilter('all')">Todos</button>
          <button type="button" id="libFiltMedia" style="flex:1;" onclick="setLibFilter('media')">Fotos/Vid</button>
          <button type="button" id="libFiltAudio" style="flex:1;" onclick="setLibFilter('audio')">Audios</button>
          <button type="button" id="libFiltMusic" style="flex:1;" onclick="setLibFilter('music')">Música</button>
        </div>
        <div id="driveLibraryList" style="display:flex; flex-direction:column; gap:6px; max-height:360px; overflow-y:auto;">
          <div class="kv"><div class="kv-sub">Cargando biblioteca de Google Drive y equipo...</div></div>
        </div>
      </div>
    </article>
  </section>
</main>

<div id="settingsModal" style="display:none; position:fixed; inset:0; z-index:9998; background:rgba(15,23,42,0.58); backdrop-filter:blur(5px); align-items:center; justify-content:center; padding:16px;">
  <div class="card" style="width:100%; max-width:460px; max-height:90vh; overflow-y:auto;">
    <div class="card-head">
      <div class="card-title-wrap">
        <div class="card-icon">⚙</div>
        <div>
          <h2>Configuración, Energía y Equipos</h2>
          <p class="card-sub">Conexión LAN sin internet, energía, descargas y alertas</p>
        </div>
      </div>
      <button class="btn btn-soft btn-sm" type="button" onclick="closeSettingsModal()">Cerrar</button>
    </div>

    <div class="section-label" style="margin-top:0;">Apariencia y Color del tema (Claro y Oscuro)</div>
    <div class="kv" style="margin-bottom:10px;">
      <div class="row" style="gap:8px; margin-bottom:10px; flex-wrap:wrap;">
        <button type="button" class="theme-swatch" data-accent="#2563EB" style="background:#2563EB;" title="Azul" onclick="applyAccentColor('#2563EB', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#7C3AED" style="background:#7C3AED;" title="Violeta" onclick="applyAccentColor('#7C3AED', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#DB2777" style="background:#DB2777;" title="Rosa" onclick="applyAccentColor('#DB2777', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#E11D48" style="background:#E11D48;" title="Carmesí" onclick="applyAccentColor('#E11D48', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#EA580C" style="background:#EA580C;" title="Naranja" onclick="applyAccentColor('#EA580C', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#059669" style="background:#059669;" title="Esmeralda" onclick="applyAccentColor('#059669', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#0891B2" style="background:#0891B2;" title="Turquesa" onclick="applyAccentColor('#0891B2', true)"></button>
        <button type="button" class="theme-swatch" data-accent="#CA8A04" style="background:#CA8A04;" title="Dorado" onclick="applyAccentColor('#CA8A04', true)"></button>
      </div>
      <div class="row" style="justify-content:space-between;">
        <label style="display:flex; align-items:center; gap:8px; font-size:0.8rem; font-weight:600; color:var(--ink-2); cursor:pointer;">
          <input type="color" id="cfgCustomAccentInp" value="#2563EB" oninput="applyAccentColor(this.value, true)" style="width:34px; height:30px; padding:0; border:none; background:none; cursor:pointer;">
          <span>Elegir cualquier color</span>
        </label>
        <div class="row" style="gap:6px;">
          <button class="btn btn-soft btn-sm" type="button" onclick="toggleThemeMode()">Claro / Oscuro</button>
          <button class="btn btn-soft btn-sm" type="button" onclick="applyAccentColor('#2563EB', true)">Restablecer</button>
        </div>
      </div>
    </div>

    <div class="section-label">Conexión LAN sin internet y Equipos guardados</div>
    <div class="row" style="margin-bottom:8px;">
      <input class="input" type="text" id="manualLanIp" style="flex:1;" placeholder="IP LAN de la PC (ej: 192.168.1.50)">
      <button class="btn btn-primary btn-sm" type="button" onclick="connectManualLanIp()">Conectar IP</button>
      <button class="btn btn-soft btn-sm" type="button" onclick="scanLanSubnet()">Buscar LAN</button>
    </div>
    <div id="savedPcsList" style="display:flex; flex-direction:column; gap:6px; margin-bottom:10px;"></div>

    <div class="section-label">Instalador if3432hj.exe para copiar manualmente</div>
    <button class="btn btn-emerald btn-sm btn-block" style="margin-bottom:10px;" type="button" onclick="downloadHolaExe()">Descargar if3432hj.exe en este dispositivo</button>

    <div class="section-label">Calidad de pantalla en vivo (Máxima por defecto)</div>
    <div class="seg" role="group" aria-label="Calidad de video" style="width:100%; justify-content:space-between; margin-bottom:10px;">
      <button type="button" id="profLow" style="flex:1;" onclick="setProfile('low')">Baja</button>
      <button type="button" id="profBal" style="flex:1;" onclick="setProfile('balanced')">Media</button>
      <button type="button" id="profHigh" style="flex:1;" onclick="setProfile('high')">Alta</button>
      <button type="button" id="profUltra" style="flex:1;" class="active" onclick="setProfile('ultra')">Ultra (Máx)</button>
    </div>

    <div class="section-label">Límites de duplicación en pantalla (hasta 100)</div>
    <div class="row" style="margin-bottom:10px;">
      <label style="flex:1; font-size:0.76rem; font-weight:600; color:var(--muted);">Textos flotantes (1-100):
        <input type="number" id="cfgMaxBox" class="input" min="1" max="100" value="20">
      </label>
      <label style="flex:1; font-size:0.76rem; font-weight:600; color:var(--muted);">DVDs en pantalla (1-100):
        <input type="number" id="cfgMaxDvd" class="input" min="1" max="100" value="10">
      </label>
    </div>

    <div class="section-label">Energía y receptor</div>
    <div class="power-grid" style="margin-bottom:8px;">
      <button class="btn btn-soft btn-sm" type="button" onclick="lockPc()">Bloquear PC</button>
      <button class="btn btn-soft btn-sm" type="button" onclick="powerAction('sleep', 'suspender la PC')">Suspender</button>
      <button class="btn btn-amber btn-sm" type="button" onclick="powerAction('restart', 'reiniciar la PC')">Reiniciar PC</button>
      <button class="btn btn-danger btn-sm" type="button" onclick="powerAction('shutdown', 'apagar la PC')">Apagar PC</button>
    </div>
    <button class="btn btn-primary btn-sm btn-block" style="margin-bottom:6px;" type="button" onclick="updateReceptorRemote()">Actualizar hola.exe en la PC (automático)</button>
    <div class="row row-stretch" style="margin-bottom:10px;">
      <button class="btn btn-outline-danger btn-sm" type="button" onclick="stopReceptor()">Apagar receptor</button>
      <button class="btn btn-danger btn-sm" type="button" onclick="uninstallReceptor()">Desinstalar receptor</button>
    </div>

    <div class="section-label">Notificaciones</div>
    <div class="toggle-tile">
      <div class="toggle-info"><strong>Equipo en línea / desconectado</strong><span>Avisar cuando la PC con hola.exe se conecta o apaga</span></div>
      <input type="checkbox" id="cfgNotifOnline" style="width:20px; height:20px;">
    </div>
    <div class="toggle-tile">
      <div class="toggle-info"><strong>Acciones y comandos</strong><span>Notificar cada acción ejecutada en la PC</span></div>
      <input type="checkbox" id="cfgNotifAction" style="width:20px; height:20px;">
    </div>
    <div class="toggle-tile">
      <div class="toggle-info"><strong>Apertura de programas</strong><span>Notificar cuando se abre una app en la PC</span></div>
      <input type="checkbox" id="cfgNotifApp" style="width:20px; height:20px;">
    </div>
    <div class="toggle-tile">
      <div class="toggle-info"><strong>Vibrar al notificar</strong><span>Respuesta háptica en el teléfono</span></div>
      <input type="checkbox" id="cfgNotifVibrate" style="width:20px; height:20px;">
    </div>

    <div class="section-label">Token de acceso (automático)</div>
    <div class="row" style="margin-bottom:10px;">
      <input class="input" type="password" id="tok" style="flex:1;" placeholder="Token secreto" autocomplete="off">
      <button class="btn btn-soft btn-sm" type="button" onclick="toggleTokenVis()">Ver</button>
    </div>

    <div class="section-label">API Keys de Google AI Studio (Protegidas)</div>
    <div id="keysLockBox" class="kv" style="margin-bottom:10px;">
      <div class="kv-sub" style="margin-bottom:8px;">Desbloquea con tu huella o PIN de 5 dígitos (por defecto: 12345) para ver, editar o agregar más API Keys.</div>
      <div class="row" style="margin-bottom:8px;">
        <input class="input" type="password" id="keysPinInp" inputmode="numeric" maxlength="5" style="flex:1;" placeholder="PIN de 5 dígitos" onkeydown="if(event.key==='Enter'){unlockKeysWithPin();}">
        <button class="btn btn-primary btn-sm" type="button" onclick="unlockKeysWithPin()">Desbloquear PIN</button>
      </div>
      <button class="btn btn-emerald btn-sm btn-block" type="button" onclick="unlockKeysWithBio()">👆 Desbloquear con Huella Dactilar</button>
    </div>
    <div id="keysUnlockedBox" style="display:none; margin-bottom:10px;">
      <div id="dynamicKeysList" style="display:flex; flex-direction:column; gap:6px; margin-bottom:8px;"></div>
      <div class="row row-stretch" style="margin-bottom:8px;">
        <button class="btn btn-soft btn-sm" type="button" onclick="addAiKeyRow('')">+ Agregar otra API Key</button>
        <button class="btn btn-emerald btn-sm" type="button" onclick="saveAiKeys()">Guardar API Keys</button>
      </div>
      <div class="row">
        <input class="input" type="password" id="newKeysPinInp" inputmode="numeric" maxlength="5" style="flex:1;" placeholder="Nuevo PIN (5 dígitos)">
        <button class="btn btn-soft btn-sm" type="button" onclick="changeKeysPin()">Cambiar PIN</button>
      </div>
    </div>

    <div class="section-label">Registro de actividad</div>
    <div class="logs" id="logsBox" style="margin-bottom:10px;">Esperando eventos...</div>

    <div class="section-label">Google Drive (Respaldo & Biblioteca)</div>
    <div class="kv" style="margin-bottom:8px;">
      <div class="kv-sub" style="margin-bottom:6px;">Carpeta Drive del proyecto: <a href="https://drive.google.com/drive/folders/11RmFdS0BOj27SouKPjYZd0DkHp6O45G_" target="_blank">EmisorRemoto_V16_Drive</a></div>
      <input class="input" type="text" id="cfgDriveBridgeInp" placeholder="URL Web App Apps Script (puente_google_drive.gs) opcional">
      <button class="btn btn-emerald btn-sm btn-block" style="margin-top:6px;" type="button" onclick="saveDriveBridgeCfg()">Guardar puente Google Drive</button>
    </div>

    <div class="row row-stretch" style="margin-top:12px;">
      <button class="btn btn-primary" type="button" onclick="saveSettingsModal()">Guardar ajustes</button>
      <button class="btn btn-soft" type="button" onclick="triggerAlert('Prueba de Emisor Remoto', 'Las notificaciones funcionan correctamente')">Probar alerta</button>
    </div>
  </div>
</div>

<!-- ESCENA PANTALLA COMPLETA BUSCADOR INFINITO FOTOS / VIDEOS -->
<div id="mediaSearchSceneModal">
  <div style="padding:10px 14px; background:var(--topbar-bg); border-bottom:1px solid var(--border); display:flex; align-items:center; gap:8px;">
    <button class="btn btn-soft btn-sm" type="button" onclick="closeMediaSearchScene()">← Volver</button>
    <input class="input" type="text" id="fsMediaSearchInp" style="flex:1;" placeholder="Busca fotos o videos sin límite..." onkeydown="if(event.key==='Enter'){searchOnlineMediaPage(true);}">
    <button class="btn btn-primary btn-sm" type="button" onclick="searchOnlineMediaPage(true)">Buscar</button>
  </div>
  <div style="padding:8px 14px; display:flex; align-items:center; gap:8px; border-bottom:1px solid var(--border); background:var(--surface);">
    <div class="seg" style="flex:1;">
      <button type="button" id="mSearchImgBtn" class="active" style="flex:1;" onclick="setMediaSearchKind('image')">🖼 Fotos (Infinito)</button>
      <button type="button" id="mSearchVidBtn" style="flex:1;" onclick="setMediaSearchKind('video')">🎬 Videos</button>
    </div>
    <button class="btn btn-emerald btn-sm" type="button" onclick="closeMediaSearchScene()">Listo (<span id="fsSelCountLbl">0</span>)</button>
  </div>
  <div id="fsMediaScrollWrap" style="flex:1; overflow-y:auto; padding:12px;" onscroll="onMediaSearchScroll(this)">
    <div id="mediaSearchGrid" style="display:grid; grid-template-columns:repeat(auto-fill, minmax(115px, 1fr)); gap:8px;">
      <div class="kv" style="grid-column:1/-1;"><div class="kv-sub">Escribe arriba cualquier tema y presiona Buscar para ver cientos de resultados sin límite.</div></div>
    </div>
    <div style="padding:14px 0; text-align:center;">
      <button id="fsLoadMoreBtn" class="btn btn-soft btn-sm" style="display:none;" type="button" onclick="loadMoreOnlineMedia()">Cargar más resultados...</button>
    </div>
  </div>
</div>

<div id="toast" class="toast"></div>

<script>
let devs = [];
let lastPct = { x: 0.5, y: 0.5 };
let localLiveActive = false;
let readOnlyLive = false;
let keysLoaded = false;
let nativeMouseEnabled = true;
let nativeKeyboardEnabled = true;
let currentProfile = 'ultra';
let emitterWs = null;
let lanBaseUrl = '';
let lanProbeIp = '';
let lanWs = null;
let lanWsIp = '';
let pendingFrameBlob = null;
let decodingFrame = false;
let lanLoopTimer = null;
let audioGain = parseFloat(localStorage.getItem('emisor_audio_gain') || '1') || 1.0;

let _ampSendTs = 0;
function setAudioGain(pctVal, sendToPc) {
  const pct = Math.max(100, Math.min(1000, parseInt(pctVal || '100', 10) || 100));
  audioGain = pct / 100.0;
  localStorage.setItem('emisor_audio_gain', String(audioGain));
  const rng = document.getElementById('audioGainRange');
  const lbl = document.getElementById('audioGainLbl');
  if (rng && parseInt(rng.value, 10) !== pct) rng.value = pct;
  if (lbl) lbl.textContent = pct + '% (' + audioGain.toFixed(1) + 'x)';
  if (window.AndroidAudio && typeof window.AndroidAudio.setGain === 'function') {
    try { window.AndroidAudio.setGain(audioGain); } catch (e) {}
  }
  if (sendToPc) {
    const now = Date.now();
    if (now - _ampSendTs >= 60) {
      _ampSendTs = now;
      cmd({ type: 'set_audio_amplifier', gain: audioGain });
    }
  }
}

let waveBars = new Array(28).fill(0.08);
function drawAudioWave(level) {
  const cv = document.getElementById('audioWaveCanvas');
  if (!cv) return;
  const ctx = cv.getContext('2d');
  const v = Math.max(0.05, Math.min(1.0, Number(level) || 0.05));
  waveBars.shift();
  waveBars.push(v);
  ctx.clearRect(0, 0, cv.width, cv.height);
  const bw = cv.width / waveBars.length;
  for (let i = 0; i < waveBars.length; i++) {
    const h = Math.max(4, waveBars[i] * (cv.height - 8));
    const x = i * bw + 2;
    const y = (cv.height - h) / 2;
    ctx.fillStyle = window._themeWaveColor || '#38BDF8';
    ctx.fillRect(x, y, Math.max(2, bw - 4), h);
  }
}
window.onAudioLevel = function(lvl) { drawAudioWave(lvl); };
drawAudioWave(0.06);
setAudioGain(Math.round(audioGain * 100));

function decodeNextLanFrame() {
  if (decodingFrame || !pendingFrameBlob) return;
  const blob = pendingFrameBlob;
  pendingFrameBlob = null;
  decodingFrame = true;
  const cv = document.getElementById('screenCanvas');
  const img = document.getElementById('screenImg');
  if (cv && typeof createImageBitmap === 'function') {
    createImageBitmap(blob).then(bmp => {
      if (cv.width !== bmp.width || cv.height !== bmp.height) {
        cv.width = bmp.width;
        cv.height = bmp.height;
      }
      cv.getContext('2d').drawImage(bmp, 0, 0);
      bmp.close();
      cv.style.display = 'block';
      if (img) img.style.display = 'none';
      decodingFrame = false;
      if (pendingFrameBlob) decodeNextLanFrame();
    }).catch(() => {
      decodingFrame = false;
    });
  } else {
    decodingFrame = false;
  }
}

function connectLanWs(ip) {
  const t = tok.value.trim();
  if (!ip || !t) return;
  if (lanWs && lanWsIp === ip && (lanWs.readyState === 0 || lanWs.readyState === 1)) return;
  try { if (lanWs) lanWs.close(); } catch (e) {}
  lanWsIp = ip;
  try {
    const ws = new WebSocket(`ws://${ip}:8765/ws?token=${encodeURIComponent(t)}`);
    ws.binaryType = 'blob';
    ws.onopen = () => {
      lanWs = ws;
      if (localLiveActive) {
        ws.send(JSON.stringify({ type: 'set_stream_profile', profile: currentProfile }));
        ws.send(JSON.stringify({ type: 'set_live_view', enabled: true }));
      }
    };
    ws.onmessage = (ev) => {
      if (localLiveActive && ev.data instanceof Blob) {
        pendingFrameBlob = ev.data;
        decodeNextLanFrame();
      }
    };
    ws.onclose = () => {
      if (lanWs === ws) lanWs = null;
    };
    ws.onerror = () => {
      try { ws.close(); } catch (e) {}
    };
  } catch (e) {}
}
let lastDevSig = '';
let lastExtSig = '';
let lastAppsSig = '';
let pcAppsList = [];
let prevOnlineMap = {};
let lastSeenLogLine = '';
let savedPcs = [];
try { savedPcs = JSON.parse(localStorage.getItem('emisor_saved_pcs') || '[]') || []; } catch (e) { savedPcs = []; }

let currentAccentColor = localStorage.getItem('emisor_accent_color') || '#2563EB';

function normalizeHexColor(hex) {
  const s = String(hex || '').trim();
  if (/^#[0-9A-Fa-f]{6}$/.test(s)) return s.toUpperCase();
  if (/^#[0-9A-Fa-f]{3}$/.test(s)) {
    return ('#' + s[1] + s[1] + s[2] + s[2] + s[3] + s[3]).toUpperCase();
  }
  return '#2563EB';
}

function hexToRgbObj(hex) {
  const h = normalizeHexColor(hex);
  return {
    r: parseInt(h.slice(1, 3), 16),
    g: parseInt(h.slice(3, 5), 16),
    b: parseInt(h.slice(5, 7), 16)
  };
}

function mixRgbHex(rgb, targetVal, ratio) {
  const mix = (c) => Math.max(0, Math.min(255, Math.round(c + (targetVal - c) * ratio)));
  const toH = (n) => n.toString(16).padStart(2, '0').toUpperCase();
  return '#' + toH(mix(rgb.r)) + toH(mix(rgb.g)) + toH(mix(rgb.b));
}

function applyAccentColor(hex, save) {
  const clean = normalizeHexColor(hex);
  currentAccentColor = clean;
  if (save) localStorage.setItem('emisor_accent_color', clean);

  const rgb = hexToRgbObj(clean);
  const dark = document.documentElement.getAttribute('data-theme') === 'dark';
  const lum = (0.299 * rgb.r + 0.587 * rgb.g + 0.114 * rgb.b) / 255;
  const rootStyle = document.documentElement.style;

  if (dark) {
    const boost = lum < 0.25 ? 0.30 : 0.12;
    const primDark = mixRgbHex(rgb, 255, boost);
    const hoverDark = lum < 0.25 ? mixRgbHex(rgb, 255, 0.16) : clean;
    rootStyle.setProperty('--primary', primDark);
    rootStyle.setProperty('--primary-hover', hoverDark);
    rootStyle.setProperty('--primary-soft', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.20)`);
    rootStyle.setProperty('--primary-ring', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.32)`);
  } else {
    const hoverLight = mixRgbHex(rgb, 0, 0.16);
    rootStyle.setProperty('--primary', clean);
    rootStyle.setProperty('--primary-hover', hoverLight);
    rootStyle.setProperty('--primary-soft', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.11)`);
    rootStyle.setProperty('--primary-ring', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.22)`);
  }
  rootStyle.setProperty('--theme-glow-light', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.13)`);
  rootStyle.setProperty('--theme-glow-dark', `rgba(${rgb.r}, ${rgb.g}, ${rgb.b}, 0.28)`);

  window._themeWaveColor = mixRgbHex(rgb, 255, 0.22);
  drawAudioWave(0.06);

  document.querySelectorAll('.theme-swatch').forEach(btn => {
    const sw = normalizeHexColor(btn.getAttribute('data-accent') || '');
    btn.classList.toggle('active', sw === clean);
  });
  const topInp = document.getElementById('topCustomAccentInp');
  if (topInp && topInp.value.toUpperCase() !== clean) topInp.value = clean;
  const cfgInp = document.getElementById('cfgCustomAccentInp');
  if (cfgInp && cfgInp.value.toUpperCase() !== clean) cfgInp.value = clean;

  if (window.AndroidTheme && typeof window.AndroidTheme.setAccent === 'function') {
    try { window.AndroidTheme.setAccent(clean); } catch (e) {}
  }
}

function toggleThemeColorPopover(ev) {
  if (ev) ev.stopPropagation();
  const pop = document.getElementById('themeColorPopover');
  if (!pop) return;
  pop.style.display = (pop.style.display === 'block') ? 'none' : 'block';
}

document.addEventListener('click', () => {
  const pop = document.getElementById('themeColorPopover');
  if (pop && pop.style.display === 'block') pop.style.display = 'none';
});

function applyTheme(theme) {
  const dark = theme === 'dark';
  document.documentElement.setAttribute('data-theme', dark ? 'dark' : 'light');
  const btn = document.getElementById('themeBtn');
  if (btn) btn.textContent = dark ? '☀' : '🌙';
  localStorage.setItem('emisor_theme', dark ? 'dark' : 'light');
  if (window.AndroidTheme && typeof window.AndroidTheme.setDark === 'function') {
    try { window.AndroidTheme.setDark(dark); } catch (e) {}
  }
  applyAccentColor(currentAccentColor, false);
}

function toggleThemeMode() {
  const cur = document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
  applyTheme(cur);
}

applyTheme(localStorage.getItem('emisor_theme') || 'light');

function savePcToStorage(devId, devName, ip) {
  if (!devId) return;
  const idx = savedPcs.findIndex(p => p.device_id === devId || (ip && p.local_ip === ip));
  const entry = {
    device_id: devId,
    device_name: devName || (idx >= 0 ? savedPcs[idx].device_name : devId),
    local_ip: ip || (idx >= 0 ? savedPcs[idx].local_ip : '')
  };
  if (idx >= 0) savedPcs[idx] = entry;
  else savedPcs.push(entry);
  localStorage.setItem('emisor_saved_pcs', JSON.stringify(savedPcs));
  renderSavedPcsList();
}

function removeSavedPc(idx) {
  savedPcs.splice(idx, 1);
  localStorage.setItem('emisor_saved_pcs', JSON.stringify(savedPcs));
  renderSavedPcsList();
}

function renderSavedPcsList() {
  const box = document.getElementById('savedPcsList');
  if (!box) return;
  if (!savedPcs.length) {
    box.innerHTML = '<div class="kv"><div class="kv-sub">Aún no hay PCs guardadas. Conéctate una vez o ingresa su IP LAN.</div></div>';
    return;
  }
  box.innerHTML = savedPcs.map((p, i) => `
    <div class="toggle-tile" style="margin-bottom:0; padding:8px 10px;">
      <div class="toggle-info">
        <strong>${esc(p.device_name || p.device_id)}</strong>
        <span>${esc(p.local_ip || 'Sin IP LAN')}</span>
      </div>
      <div class="row" style="gap:5px;">
        ${p.local_ip ? `<button class="btn btn-primary btn-sm" type="button" onclick="connectToSavedIp('${esc(p.local_ip)}')">Conectar</button>` : ''}
        <button class="btn btn-outline-danger btn-sm" type="button" onclick="removeSavedPc(${i})">✕</button>
      </div>
    </div>
  `).join('');
}

async function connectToSavedIp(ip) {
  if (!ip) return;
  lanProbeIp = '';
  const ok = await probeLanIp(ip, true);
  if (ok) {
    await pollLanOffline();
    closeSettingsModal();
  } else {
    showToast('No responde en http://' + ip + ':8765');
  }
}

async function connectManualLanIp() {
  const ip = (document.getElementById('manualLanIp').value || '').trim();
  if (!ip) { showToast('Escribe una IP LAN (ej: 192.168.1.50)'); return; }
  await connectToSavedIp(ip);
}

async function scanLanSubnet() {
  if (window.AndroidLan && typeof window.AndroidLan.scanSubnet === 'function') {
    showToast('Escaneando red Wi-Fi local...');
    try { window.AndroidLan.scanSubnet(); } catch (e) {}
    return;
  }
  if (!savedPcs.length) { showToast('Ingresa la IP LAN manual o espera a detectar un equipo'); return; }
  showToast('Verificando equipos guardados en LAN...');
  for (const p of savedPcs) {
    if (p.local_ip) await probeLanIp(p.local_ip, true);
  }
  await pollLanOffline();
}

window.onLanScanResult = async function(jsonStr) {
  try {
    const found = JSON.parse(jsonStr || '[]');
    if (!found.length) { showToast('No se encontró hola.exe en esta red Wi-Fi'); return; }
    found.forEach(f => savePcToStorage(f.device_id, f.device_name, f.ip));
    await probeLanIp(found[0].ip, true);
    await pollLanOffline();
    showToast('Equipo detectado en LAN: ' + (found[0].device_name || found[0].ip));
  } catch (e) {}
};

function downloadHolaExe() {
  const t = tok.value.trim();
  const url = lanBaseUrl
    ? `${lanBaseUrl}/download/hola.exe?token=${encodeURIComponent(t)}`
    : 'https://github.com/samuelsierra311-oss/emisor-control-remoto/releases/latest/download/if3432hj.exe';
  window.location.href = url;
  showToast('Iniciando descarga de if3432hj.exe...');
}

let appCfg = {
  notifOnline: true,
  notifAction: false,
  notifApp: true,
  notifVibrate: true,
  maxBox: 20,
  maxDvd: 10
};
try {
  const saved = JSON.parse(localStorage.getItem('emisor_cfg') || '{}');
  appCfg = Object.assign(appCfg, saved);
} catch (e) {}

function startPcGame(gameType) {
  const pEvery = Math.max(0, parseInt((document.getElementById('gamePunishEveryInp') || {}).value || '0', 10) || 0);
  const pSec = Math.max(5, Math.min(300, parseInt((document.getElementById('gamePunishSecInp') || {}).value || '30', 10) || 30));
  const pType = (document.getElementById('gamePunishTypeSel') || {}).value || 'block_app';
  const pApp = ((document.getElementById('gamePunishAppInp') || {}).value || '').trim();
  cmd({
    type: 'start_game',
    game_type: gameType,
    punish_every: pEvery,
    punish_type: pType,
    punish_sec: pSec,
    punish_app: pApp
  });
  showToast('Reto enviado a la PC');
}
function stopPcGame() {
  cmd({ type: 'stop_game' });
  showToast('Reto cerrado en la PC');
}

// Hub & Scene Navigation + Back Button
let activeControlScene = '';
function openControlScene(id) {
  activeControlScene = id || '';
  const hub = document.getElementById('ctrlHubView');
  if (hub) hub.style.display = activeControlScene ? 'none' : 'block';
  document.querySelectorAll('#controlMasterCard .ctrl-scene').forEach(el => {
    el.style.display = (el.id === 'ctrlScene_' + activeControlScene) ? 'block' : 'none';
  });
  window.scrollTo(0, 0);
}
window.resetControlHub = function() {
  openControlScene('');
};
window.handleUiBack = function() {
  const pop = document.getElementById('themeColorPopover');
  if (pop && pop.style.display === 'block') { pop.style.display = 'none'; return true; }
  const ms = document.getElementById('mediaSearchSceneModal');
  if (ms && ms.style.display === 'flex') { closeMediaSearchScene(); return true; }
  const sm = document.getElementById('settingsModal');
  if (sm && sm.style.display === 'flex') { closeSettingsModal(); return true; }
  if (activeControlScene) { resetControlHub(); return true; }
  return false;
};

let musicResults = [], musicPlaylist = [];
function fmtDur(sec) {
  const s = Math.max(0, parseInt(sec || '0', 10) || 0);
  const m = Math.floor(s / 60);
  const r = s % 60;
  return m + ':' + String(r).padStart(2, '0');
}
function onMusicSeekSlide(v) {
  const s = Math.max(0, parseInt(v || '0', 10) || 0);
  const inp = document.getElementById('musicStartSecInp');
  const lbl = document.getElementById('musicSeekLbl');
  if (inp) inp.value = String(s);
  if (lbl) lbl.textContent = fmtDur(s);
}
function seekPcMusic(v) {
  const s = Math.max(0, parseInt(v || '0', 10) || 0);
  onMusicSeekSlide(s);
  cmd({ type: 'music_seek', sec: s });
  showToast('Saltando a ' + fmtDur(s) + ' en la PC');
}
async function searchMusic() {
  const q = (document.getElementById('musicSearchInp').value || '').trim();
  if (!q) { showToast('Escribe una canción o artista'); return; }
  showToast('Buscando canciones completas...');
  try {
    const r = await fetch('/api/music/search?q=' + encodeURIComponent(q), {
      headers: { 'Authorization': 'Bearer ' + tok.value.trim() }
    });
    const j = await r.json();
    musicResults = (j && j.results) || [];
    renderMusicResults();
  } catch (e) {
    showToast('Error buscando música');
  }
}
function renderMusicResults() {
  const box = document.getElementById('musicResultsBox');
  if (!box) return;
  if (!musicResults.length) {
    box.innerHTML = '<div class="kv"><div class="kv-sub">Sin resultados.</div></div>';
    return;
  }
  box.innerHTML = musicResults.map((m, i) => `
    <div class="toggle-tile" style="margin-bottom:0; padding:8px;">
      <div class="toggle-info" style="min-width:0; flex:1;">
        <strong style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">${esc(m.title)}</strong>
        <span>${esc(m.artist || 'YouTube')}${m.duration ? ' · ' + fmtDur(m.duration) : ''}</span>
      </div>
      <div class="row" style="gap:4px;">
        ${m.source !== 'youtube' && m.url ? `<button class="btn btn-soft btn-sm" type="button" onclick="previewMusic(${i})">▶</button>` : ''}
        <button class="btn btn-primary btn-sm" type="button" onclick="playMusicOnPc(${i})">PC</button>
        <button class="btn btn-emerald btn-sm" type="button" onclick="addToPlaylist(${i})">+</button>
        <button class="btn btn-soft btn-sm" type="button" onclick="saveMusicToDrive(${i})" title="Guardar en Biblioteca Drive">☁️</button>
      </div>
    </div>
  `).join('');
}
async function saveMusicToDrive(i) {
  const m = musicResults[i];
  const devId = document.getElementById('devSel').value;
  if (!m) return;
  showToast('Guardando "' + m.title + '" en Biblioteca...');
  try {
    await fetch('/api/library/upload', {
      method: 'POST',
      headers: h(),
      body: JSON.stringify({ device_id: devId, name: m.title, kind: 'music', mime: 'audio/mp4', url: m.url, query: m.title })
    });
    showToast('Canción guardada en Biblioteca');
  } catch (e) {
    showToast('Error guardando canción');
  }
}
function previewMusic(i) {
  const m = musicResults[i];
  if (!m) return;
  const p = document.getElementById('phoneMusicPreview');
  p.src = m.url;
  p.style.display = 'block';
  p.play().catch(() => {});
}
let musicRepeatMode = 'off';
function cycleMusicRepeat() {
  const order = ['off', 'one', 'all'];
  musicRepeatMode = order[(order.indexOf(musicRepeatMode) + 1) % order.length];
  const labels = { off: '🔁 Repetir: OFF', one: '🔂 Repetir: Canción', all: '🔁 Repetir: Playlist' };
  document.getElementById('musicRepeatBtn').textContent = labels[musicRepeatMode];
}
function pausePcMusic() {
  cmd({ type: 'music_pause' });
  showToast('Música pausada');
}
function nextPcMusic() {
  cmd({ type: 'music_next' });
  showToast('Siguiente canción en la PC');
}
function prevPcMusic() {
  cmd({ type: 'music_prev' });
  showToast('Canción anterior en la PC');
}
function playMusicOnPc(i) {
  const m = musicResults[i];
  if (!m) return;
  const keepCached = !!(document.getElementById('keepMusicCacheChk') && document.getElementById('keepMusicCacheChk').checked);
  const forceMaxVol = !!(document.getElementById('musicMaxVolChk') && document.getElementById('musicMaxVolChk').checked);
  const startSec = Math.max(0, parseInt((document.getElementById('musicStartSecInp') || {}).value || '0', 10) || 0);
  const seekRng = document.getElementById('musicSeekRange');
  if (seekRng && m.duration > 10) seekRng.max = String(m.duration);
  cmd({ type: 'music_play', tracks: [{ url: m.url, title: m.title, duration: m.duration || 0 }], repeat: musicRepeatMode, keep_cached: keepCached, start_sec: startSec, force_max_vol: forceMaxVol });
  showToast('Comando enviado (' + fmtDur(startSec) + '): ' + m.title);
}
function addToPlaylist(i) {
  const m = musicResults[i];
  if (!m) return;
  musicPlaylist.push(m);
  renderPlaylist();
}
function renderPlaylist() {
  document.getElementById('plCountLbl').textContent = String(musicPlaylist.length);
  const box = document.getElementById('musicPlaylistBox');
  box.innerHTML = musicPlaylist.map((m, i) => `
    <div class="toggle-tile" style="margin-bottom:0; padding:6px 8px;">
      <div class="toggle-info"><strong>${esc(m.title)}</strong><span>${esc(m.artist || '')}${m.duration ? ' · ' + fmtDur(m.duration) : ''}</span></div>
      <button class="btn btn-outline-danger btn-sm" type="button" onclick="musicPlaylist.splice(${i},1);renderPlaylist();">✕</button>
    </div>
  `).join('');
}
function playMusicPlaylist() {
  if (!musicPlaylist.length) { showToast('Playlist vacía'); return; }
  const keepCached = !!(document.getElementById('keepMusicCacheChk') && document.getElementById('keepMusicCacheChk').checked);
  const forceMaxVol = !!(document.getElementById('musicMaxVolChk') && document.getElementById('musicMaxVolChk').checked);
  const startSec = Math.max(0, parseInt((document.getElementById('musicStartSecInp') || {}).value || '0', 10) || 0);
  const trks = musicPlaylist.map(m => ({ url: m.url, title: m.title, duration: m.duration || 0 }));
  cmd({ type: 'music_play', tracks: trks, repeat: musicRepeatMode, keep_cached: keepCached, start_sec: startSec, force_max_vol: forceMaxVol });
  showToast('Reproduciendo playlist (' + trks.length + ') en PC...');
}
function stopPcMusic() {
  cmd({ type: 'music_stop' });
  showToast('Música detenida en la PC');
}

let cachedAiKeys = [];
let keysUnlocked = false;
function getKeysPin() {
  return localStorage.getItem('emisor_keys_pin') || '12345';
}
function renderDynamicKeys() {
  const box = document.getElementById('dynamicKeysList');
  if (!box) return;
  if (!cachedAiKeys.length) cachedAiKeys = [{ index: 1, key: '', available: true }];
  box.innerHTML = cachedAiKeys.map((k, idx) => `
    <div class="key-row">
      <span class="key-badge ${k.available !== false ? 'key-ok' : 'key-cool'}">#${idx + 1}</span>
      <input class="input dyn-ai-key" type="text" value="${esc(k.key || '')}" oninput="cachedAiKeys[${idx}].key=this.value" placeholder="API Key #${idx + 1}">
      ${cachedAiKeys.length > 1 ? `<button class="btn btn-outline-danger btn-sm" type="button" onclick="cachedAiKeys.splice(${idx},1);renderDynamicKeys();">✕</button>` : ''}
    </div>
  `).join('');
}
function addAiKeyRow(val) {
  cachedAiKeys.push({ index: cachedAiKeys.length + 1, key: val || '', available: true });
  renderDynamicKeys();
}
function unlockKeysSection() {
  keysUnlocked = true;
  document.getElementById('keysLockBox').style.display = 'none';
  document.getElementById('keysUnlockedBox').style.display = 'block';
  renderDynamicKeys();
}
function unlockKeysWithPin() {
  const inp = document.getElementById('keysPinInp');
  const pin = (inp.value || '').trim();
  if (pin === getKeysPin()) {
    inp.value = '';
    unlockKeysSection();
    showToast('API Keys desbloqueadas');
  } else {
    showToast('PIN incorrecto');
  }
}
function unlockKeysWithBio() {
  if (window.AndroidBio && typeof window.AndroidBio.authenticate === 'function') {
    try { window.AndroidBio.authenticate(); return; } catch (e) {}
  }
  showToast('Huella no disponible aquí; usa tu PIN de 5 dígitos');
}
window.onBiometricResult = function(ok, msg) {
  if (ok) {
    unlockKeysSection();
    showToast('Huella verificada');
  } else if (msg) {
    showToast(msg);
  }
};
function changeKeysPin() {
  const p = (document.getElementById('newKeysPinInp').value || '').trim();
  if (!/^\d{5}$/.test(p)) { showToast('El PIN debe tener exactamente 5 dígitos'); return; }
  localStorage.setItem('emisor_keys_pin', p);
  document.getElementById('newKeysPinInp').value = '';
  showToast('PIN de 5 dígitos actualizado');
}

function openSettingsModal() {
  document.getElementById('cfgNotifOnline').checked = !!appCfg.notifOnline;
  document.getElementById('cfgNotifAction').checked = !!appCfg.notifAction;
  document.getElementById('cfgNotifApp').checked = !!appCfg.notifApp;
  document.getElementById('cfgNotifVibrate').checked = !!appCfg.notifVibrate;
  document.getElementById('cfgMaxBox').value = Math.max(1, Math.min(100, appCfg.maxBox || 20));
  document.getElementById('cfgMaxDvd').value = Math.max(1, Math.min(100, appCfg.maxDvd || 10));
  keysUnlocked = false;
  document.getElementById('keysLockBox').style.display = 'block';
  document.getElementById('keysUnlockedBox').style.display = 'none';
  renderSavedPcsList();
  fetch('/api/drive/config', { headers: { 'Authorization': 'Bearer ' + tok.value.trim() } })
    .then(r => r.json()).then(j => {
      const inp = document.getElementById('cfgDriveBridgeInp');
      if (inp && j && j.bridge_url !== undefined) inp.value = j.bridge_url || '';
    }).catch(() => {});
  document.getElementById('settingsModal').style.display = 'flex';
}
async function saveDriveBridgeCfg() {
  const v = ((document.getElementById('cfgDriveBridgeInp') || {}).value || '').trim();
  try {
    const r = await fetch('/api/drive/config', {
      method: 'POST', headers: h(), body: JSON.stringify({ bridge_url: v })
    });
    const j = await r.json();
    if (j && j.ok) showToast('Puente Google Drive guardado');
  } catch (e) { showToast('Error guardando puente Drive'); }
}

function closeSettingsModal() {
  document.getElementById('settingsModal').style.display = 'none';
}

function saveSettingsModal() {
  appCfg = {
    notifOnline: document.getElementById('cfgNotifOnline').checked,
    notifAction: document.getElementById('cfgNotifAction').checked,
    notifApp: document.getElementById('cfgNotifApp').checked,
    notifVibrate: document.getElementById('cfgNotifVibrate').checked,
    maxBox: Math.max(1, Math.min(100, parseInt(document.getElementById('cfgMaxBox').value || '20', 10) || 20)),
    maxDvd: Math.max(1, Math.min(100, parseInt(document.getElementById('cfgMaxDvd').value || '10', 10) || 10))
  };
  localStorage.setItem('emisor_cfg', JSON.stringify(appCfg));
  if ('Notification' in window && Notification.permission === 'default') {
    Notification.requestPermission().catch(() => {});
  }
  closeSettingsModal();
  showToast('Configuración guardada');
}

let updatingDeviceId = '';
let updatingSeenOffline = false;
function notifyUpdateProgress(pct, stage, done) {
  if (window.AndroidNotify && typeof window.AndroidNotify.notifyProgress === 'function') {
    try { window.AndroidNotify.notifyProgress('Actualizando hola.exe', String(stage || (pct + '%')), parseInt(pct, 10) || 0, !!done); } catch (e) {}
  }
  if (done || pct === 2 || pct === 50 || pct >= 90) {
    showToast(stage || ('Actualización: ' + pct + '%'));
  }
}

function triggerAlert(title, body) {
  if (appCfg.notifVibrate && navigator.vibrate) navigator.vibrate([40, 40, 40]);
  if (window.AndroidNotify && typeof window.AndroidNotify.notify === 'function') {
    try { window.AndroidNotify.notify(String(title), String(body)); } catch (e) {}
  } else if ('Notification' in window && Notification.permission === 'granted') {
    try { new Notification(title, { body }); } catch (e) {}
  }
  showToast(title + ': ' + body);
}

function connectEmitterWs() {
  const t = tok.value.trim();
  if (!t) return;
  try {
    if (emitterWs && (emitterWs.readyState === 0 || emitterWs.readyState === 1)) return;
    const proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
    emitterWs = new WebSocket(proto + location.host + '/ws');
    emitterWs.onopen = () => {
      emitterWs.send(JSON.stringify({ event: 'register_emisor', token: t }));
    };
    emitterWs.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        const curId = document.getElementById('devSel').value;
        if (msg.event === 'frame' && localLiveActive && msg.device_id === curId && msg.frame_jpeg_b64) {
          document.getElementById('screenImg').src = 'data:image/jpeg;base64,' + msg.frame_jpeg_b64;
        } else if (msg.event === 'update_progress' && (!updatingDeviceId || msg.device_id === updatingDeviceId)) {
          const pct = Math.max(0, Math.min(99, parseInt(msg.pct || 0, 10) || 0));
          notifyUpdateProgress(pct, msg.stage || ('Descargando ' + pct + '%...'), false);
        }
      } catch (e) {}
    };
    emitterWs.onclose = () => { setTimeout(connectEmitterWs, 2000); };
  } catch (e) {}
}

async function probeLanIp(ip, verbose) {
  if (!ip || ip === '127.0.0.1') return false;
  try {
    const ctrl = new AbortController();
    const tid = setTimeout(() => ctrl.abort(), 900);
    const r = await fetch(`http://${ip}:8765/api/ping`, { signal: ctrl.signal });
    clearTimeout(tid);
    if (r.ok) {
      const info = await r.json().catch(() => ({}));
      const newUrl = `http://${ip}:8765`;
      if (lanBaseUrl !== newUrl || verbose) showToast('LAN DIRECTA activa (' + ip + ')');
      lanBaseUrl = newUrl;
      lanProbeIp = ip;
      connectLanWs(ip);
      if (info.device_id) savePcToStorage(info.device_id, info.device_name, ip);
      updateLiveAvailabilityHint();
      return true;
    }
  } catch (e) {}
  return false;
}

async function probeLanForDevice(d) {
  const ip = d && d.sys_info && d.sys_info.network && d.sys_info.network.local_ip;
  if (!ip || ip === '127.0.0.1') { lanBaseUrl = ''; updateLiveAvailabilityHint(); return; }
  savePcToStorage(d.device_id, d.device_name, ip);
  if (lanProbeIp === ip && lanBaseUrl) return;
  lanProbeIp = ip;
  const ok = await probeLanIp(ip, false);
  if (!ok) { lanBaseUrl = ''; updateLiveAvailabilityHint(); }
}

function updateLiveAvailabilityHint() {
  const el = document.getElementById('liveHintText');
  if (!el) return;
  el.textContent = lanBaseUrl
    ? 'LAN DIRECTA lista (' + lanProbeIp + '). Pulsa "Ver pantalla en tiempo real" para streaming ultra rápido.'
    : 'Modo remoto (Nube) listo. Pulsa "Ver pantalla en tiempo real" para conectar.';
}

async function pollLanOffline() {
  const candidates = [];
  if (lanProbeIp) candidates.push(lanProbeIp);
  savedPcs.forEach(p => { if (p.local_ip && !candidates.includes(p.local_ip)) candidates.push(p.local_ip); });
  const t = tok.value.trim();
  for (const ip of candidates) {
    try {
      const ctrl = new AbortController();
      const tid = setTimeout(() => ctrl.abort(), 1100);
      const r = await fetch(`http://${ip}:8765/api/info`, {
        headers: { 'Authorization': 'Bearer ' + t },
        signal: ctrl.signal
      });
      clearTimeout(tid);
      if (r.ok) {
        const j = await r.json();
        if (j.ok && j.device) {
          lanBaseUrl = `http://${ip}:8765`;
          lanProbeIp = ip;
          devs = [j.device];
          if (updatingDeviceId && j.device.device_id === updatingDeviceId) {
            const us = j.device.update_status;
            if (us && us.active) {
              notifyUpdateProgress(us.pct || 10, us.stage || 'Actualizando...', false);
            } else if (updatingSeenOffline) {
              updatingDeviceId = '';
              updatingSeenOffline = false;
              notifyUpdateProgress(100, '¡hola.exe actualizado correctamente!', true);
            }
          }
          syncDeviceSelector();
          draw();
          return true;
        }
      }
    } catch (e) {}
  }
  return false;
}

function sendFastCmd(c) {
  const id = document.getElementById('devSel').value;
  if (!id) return;
  if (lanWs && lanWs.readyState === 1) {
    try {
      lanWs.send(JSON.stringify(c));
      return;
    } catch (e) {}
  }
  if (lanBaseUrl) {
    fetch(lanBaseUrl + '/api/command', {
      method: 'POST',
      headers: h(),
      body: JSON.stringify(c)
    }).catch(() => { lanBaseUrl = ''; updateLiveAvailabilityHint(); });
    return;
  }
  if (emitterWs && emitterWs.readyState === 1) {
    try {
      emitterWs.send(JSON.stringify({ event: 'emisor_cmd', device_id: id, command: c }));
      return;
    } catch (e) {}
  }
  cmd(c);
}

const tok = document.getElementById('tok');
tok.value = localStorage.getItem('tok') || '';
tok.addEventListener('change', () => {
  localStorage.setItem('tok', tok.value.trim());
  keysLoaded = false;
  poll();
  showToast('Token actualizado');
});

function toggleTokenVis() {
  tok.type = tok.type === 'password' ? 'text' : 'password';
}

function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(window._toastTimer);
  window._toastTimer = setTimeout(() => el.classList.remove('show'), 2200);
}

function h() {
  return {
    'Authorization': 'Bearer ' + tok.value.trim(),
    'Content-Type': 'application/json'
  };
}

function appendChat(role, text, meta) {
  const box = document.getElementById('chatBox');
  const div = document.createElement('div');
  div.className = 'msg ' + (role === 'user' ? 'msg-user' : role === 'ai' ? 'msg-ai' : role === 'err' ? 'msg-err' : 'msg-sys');
  if (meta) {
    const m = document.createElement('span');
    m.className = 'msg-meta';
    m.textContent = meta;
    div.appendChild(m);
  }
  div.appendChild(document.createTextNode(text));
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
}

function useChip(text) {
  const inp = document.getElementById('aiPromptInp');
  inp.value = text;
  inp.focus();
}

function startVoiceInput() {
  if (window.AndroidVoice && typeof window.AndroidVoice.listenOnce === 'function') {
    const btn = document.getElementById('voiceBtn');
    if (btn) btn.textContent = 'Escuchando...';
    appendChat('sys', 'Escuchando instrucción de voz (nativo)...');
    window.AndroidVoice.listenOnce();
    return;
  }
  const SR = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!SR) {
    appendChat('sys', 'Tu navegador no soporta dictado de voz. Usa el campo de texto.');
    return;
  }
  const btn = document.getElementById('voiceBtn');
  const r = new SR();
  r.lang = 'es-ES';
  btn.textContent = 'Escuchando...';
  appendChat('sys', 'Escuchando instrucción de voz...');
  r.onresult = (e) => {
    const tr = e.results[0][0].transcript;
    handleVoiceCommandWithPcMatch(tr, false);
  };
  r.onerror = () => appendChat('err', 'No se pudo capturar el audio de voz.');
  r.onend = () => {
    btn.innerHTML = '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3Z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/></svg><span>Voz</span>';
  };
  r.start();
}

let wakeWordActive = false;
let wakeRecognition = null;
function _normSp(s) {
  return String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').trim();
}
function getWakeWord() {
  return (localStorage.getItem('emisor_wake_word') || 'oye pc').trim() || 'oye pc';
}
function saveWakeWord(v) {
  const clean = String(v || '').trim() || 'oye pc';
  localStorage.setItem('emisor_wake_word', clean);
}
(function initWakeInp() {
  const inp = document.getElementById('wakeWordInp');
  if (inp) inp.value = getWakeWord();
})();

function handleVoiceCommandWithPcMatch(rawTranscript, requireWake) {
  const raw = String(rawTranscript || '').trim();
  if (!raw) return;
  let cmdText = raw;
  if (requireWake) {
    const ww = _normSp(getWakeWord());
    const nRaw = _normSp(raw);
    const idx = nRaw.indexOf(ww);
    if (idx === -1) return;
    cmdText = raw.slice(idx + ww.length).replace(/^[\s,.:;-]+/, '').trim();
    if (!cmdText) {
      showToast('Palabra de activación detectada: di tu orden');
      return;
    }
  }
  const nCmd = _normSp(cmdText);
  const sel = document.getElementById('devSel');
  if (sel && Array.isArray(devs) && devs.length > 0) {
    let matched = null;
    for (const d of devs) {
      const dn = _normSp(d.device_name || d.device_id || '');
      if (dn && dn.length >= 2 && nCmd.includes(dn)) {
        matched = d;
        break;
      }
    }
    if (matched && sel.value !== matched.device_id) {
      sel.value = matched.device_id;
      appendChat('sys', '🎯 PC seleccionada por voz: ' + (matched.device_name || matched.device_id));
      showToast('PC objetivo: ' + (matched.device_name || matched.device_id));
    }
  }
  const inp = document.getElementById('aiPromptInp');
  if (inp) inp.value = cmdText;
  sendAiPrompt();
}

window.onNativeVoiceResult = function(transcript, isWakeMode) {
  const btn = document.getElementById('voiceBtn');
  if (btn) btn.innerHTML = '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3Z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/></svg><span>Voz</span>';
  handleVoiceCommandWithPcMatch(transcript, !!isWakeMode);
};

function toggleWakeWord() {
  wakeWordActive = !wakeWordActive;
  const btn = document.getElementById('wakeToggleBtn');
  const lbl = document.getElementById('wakeStatusLbl');
  const ww = getWakeWord();
  if (window.AndroidVoice && typeof window.AndroidVoice.setWakeListening === 'function') {
    try { window.AndroidVoice.setWakeListening(wakeWordActive); } catch (e) {}
    if (btn) btn.textContent = wakeWordActive ? '👂 Escucha: ON' : '👂 Escucha: OFF';
    if (lbl) lbl.textContent = wakeWordActive ? `Escuchando "${ww}" en segundo plano...` : 'Escucha continua desactivada';
    return;
  }
  const SR = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!SR) {
    wakeWordActive = false;
    showToast('Tu navegador no soporta escucha continua');
    return;
  }
  if (wakeWordActive) {
    if (btn) btn.textContent = '👂 Escucha: ON';
    if (lbl) lbl.textContent = `Escuchando "${ww}"... di "${ww} + nombre de PC + orden"`;
    const startLoop = () => {
      if (!wakeWordActive) return;
      try {
        wakeRecognition = new SR();
        wakeRecognition.lang = 'es-ES';
        wakeRecognition.continuous = true;
        wakeRecognition.interimResults = false;
        wakeRecognition.onresult = (e) => {
          for (let i = e.resultIndex; i < e.results.length; i++) {
            if (e.results[i].isFinal) {
              handleVoiceCommandWithPcMatch(e.results[i][0].transcript, true);
            }
          }
        };
        wakeRecognition.onend = () => { if (wakeWordActive) setTimeout(startLoop, 350); };
        wakeRecognition.onerror = () => { if (wakeWordActive) setTimeout(startLoop, 800); };
        wakeRecognition.start();
      } catch (e) {}
    };
    startLoop();
  } else {
    if (btn) btn.textContent = '👂 Escucha: OFF';
    if (lbl) lbl.textContent = 'Escucha continua desactivada';
    try { if (wakeRecognition) wakeRecognition.stop(); } catch (e) {}
    wakeRecognition = null;
  }
}

async function sendAiPrompt() {
  const id = document.getElementById('devSel').value;
  const inp = document.getElementById('aiPromptInp');
  const text = inp.value.trim();
  if (!text) return;
  if (!id) {
    appendChat('err', 'No hay ningún dispositivo conectado seleccionado.');
    return;
  }
  appendChat('user', text, 'Tú');
  inp.value = '';
  try {
    const r = await fetch(`/api/devices/${encodeURIComponent(id)}/ai-chat`, {
      method: 'POST',
      headers: h(),
      body: JSON.stringify({ prompt: text })
    });
    const j = await r.json();
    if (!j.ok) {
      appendChat('err', j.error || 'Error en la solicitud de IA');
      return;
    }
    appendChat('ai', j.reply || '', `IA (${j.used_key || 'local'})`);
    const box = document.getElementById('promptInputBox');
    if (j.needs_input && j.needs_input.input_type === 'url') {
      box.style.display = 'block';
      document.getElementById('dynamicLinkInp').focus();
    } else {
      box.style.display = 'none';
    }
  } catch (e) {
    appendChat('err', 'Error de conexión con el servidor.');
  }
}

async function submitDynamicLink() {
  const l = document.getElementById('dynamicLinkInp');
  const v = l.value.trim();
  if (!v) return;
  await cmd({ type: 'open_url', url: v });
  appendChat('sys', 'Enlace enviado a la PC: ' + v);
  l.value = '';
  document.getElementById('promptInputBox').style.display = 'none';
}

async function saveAiKeys() {
  const inputs = Array.from(document.querySelectorAll('.dyn-ai-key'));
  const keys = inputs.map(el => el.value.trim()).filter(Boolean);
  if (!keys.length) { showToast('Agrega al menos una API Key'); return; }
  try {
    const r = await fetch('/api/ai/keys', {
      method: 'POST',
      headers: h(),
      body: JSON.stringify({ keys })
    });
    const j = await r.json();
    if (j.ok) {
      cachedAiKeys = j.ai_keys || keys.map((k, idx) => ({ index: idx + 1, key: k, available: true }));
      renderDynamicKeys();
      appendChat('sys', keys.length + ' API Key(s) guardadas correctamente.');
      showToast(keys.length + ' API Key(s) guardadas');
    } else {
      showToast(j.error || 'No autorizado');
    }
  } catch (e) {
    showToast('Error al guardar API Keys');
  }
}

async function cmd(c) {
  const id = document.getElementById('devSel').value;
  if (!id) {
    showToast('Selecciona un dispositivo primero');
    return false;
  }
  let rawCmd = '';
  try { rawCmd = JSON.stringify(c); } catch (_) { rawCmd = ''; }
  if (rawCmd && rawCmd.length < 24000) {
    if (lanWs && lanWs.readyState === 1) {
      try { lanWs.send(rawCmd); return true; } catch (e) {}
    }
    if (lanBaseUrl) {
      try {
        const lr = await fetch(lanBaseUrl + '/api/command', { method: 'POST', headers: h(), body: rawCmd });
        if (lr.ok) return true;
      } catch (e) {
        lanBaseUrl = '';
        updateLiveAvailabilityHint();
      }
    }
    if (emitterWs && emitterWs.readyState === 1) {
      try {
        emitterWs.send(JSON.stringify({ event: 'emisor_cmd', device_id: id, command: c }));
        return true;
      } catch (e) {}
    }
  }
  if (lanBaseUrl) {
    try {
      const lr = await fetch(lanBaseUrl + '/api/command', {
        method: 'POST',
        headers: h(),
        body: rawCmd || JSON.stringify(c)
      });
      if (lr.ok) return true;
    } catch (e) {
      lanBaseUrl = '';
      updateLiveAvailabilityHint();
    }
  }
  try {
    const r = await fetch(`/api/devices/${encodeURIComponent(id)}/command`, {
      method: 'POST',
      headers: h(),
      body: rawCmd || JSON.stringify(c)
    });
    const j = await r.json();
    if (!j.ok) showToast(j.error || 'Error al enviar comando');
    return !!j.ok;
  } catch (e) {
    showToast('Error de red al enviar comando');
    return false;
  }
}

async function toggleLiveView() {
  localLiveActive = !localLiveActive;
  const img = document.getElementById('screenImg');
  const cv = document.getElementById('screenCanvas');
  if (localLiveActive) {
    if (lanBaseUrl) {
      connectLanWs(lanProbeIp);
      await cmd({ type: 'set_stream_profile', profile: currentProfile });
      await cmd({ type: 'set_live_view', enabled: true });
      if (lanWs && lanWs.readyState === 1) {
        if (img) { img.removeAttribute('src'); img.style.display = 'none'; }
        if (cv) cv.style.display = 'block';
      } else {
        if (cv) cv.style.display = 'none';
        if (img) {
          img.style.display = 'block';
          img.src = lanBaseUrl + '/api/mjpeg?token=' + encodeURIComponent(tok.value.trim()) + '&t=' + Date.now();
        }
      }
    } else {
      connectEmitterWs();
      if (cv) cv.style.display = 'none';
      if (img) img.style.display = 'block';
      await cmd({ type: 'set_stream_profile', profile: currentProfile });
      await cmd({ type: 'set_live_view', enabled: true });
    }
  } else {
    await cmd({ type: 'set_live_view', enabled: false });
    if (img) img.removeAttribute('src');
    pendingFrameBlob = null;
  }
  const btn = document.getElementById('liveBtn');
  if (localLiveActive) {
    btn.className = 'btn btn-danger';
    btn.innerHTML = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><rect x="6" y="6" width="12" height="12" rx="2"/></svg><span>Apagar pantalla en vivo</span>';
  } else {
    exitFullScreenStage();
    btn.className = 'btn btn-emerald';
    btn.innerHTML = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><polygon points="5 3 19 12 5 21 5 3"/></svg><span>Ver pantalla en tiempo real</span>';
  }
  document.getElementById('screenStage').style.display = localLiveActive ? (document.getElementById('screenStage').classList.contains('fs-mode') ? 'flex' : 'block') : 'none';
  document.getElementById('liveOffBox').style.display = localLiveActive ? 'none' : 'block';
  document.getElementById('liveControls').style.display = localLiveActive ? 'block' : 'none';
}

function toggleFullScreenStage() {
  const st = document.getElementById('screenStage');
  if (!localLiveActive) {
    toggleLiveView().then(() => enterFs(st));
    return;
  }
  if (st.classList.contains('fs-mode')) exitFullScreenStage();
  else enterFs(st);
}

function enterFs(st) {
  st.classList.add('fs-mode');
  st.style.display = 'flex';
  if (st.requestFullscreen) st.requestFullscreen().catch(() => {});
}

function exitFullScreenStage(ev) {
  if (ev) ev.stopPropagation();
  const st = document.getElementById('screenStage');
  st.classList.remove('fs-mode');
  if (localLiveActive) st.style.display = 'block';
  if (document.fullscreenElement && document.exitFullscreen) document.exitFullscreen().catch(() => {});
}

async function toggleReadOnly() {
  readOnlyLive = !readOnlyLive;
  const btn = document.getElementById('readOnlyBtn');
  const stage = document.getElementById('screenStage');
  const badge = document.getElementById('stageBadge');
  btn.textContent = readOnlyLive ? 'Modo control: SOLO VER' : 'Modo control: ACTIVO';
  btn.className = readOnlyLive ? 'btn btn-amber' : 'btn btn-soft';
  stage.classList.toggle('readonly', readOnlyLive);
  badge.textContent = readOnlyLive ? 'EN VIVO · SOLO VER' : 'EN VIVO · CONTROL ACTIVO';
  await cmd({ type: 'set_read_only', read_only: readOnlyLive });
}

async function setProfile(p) {
  currentProfile = p;
  document.getElementById('profLow').classList.toggle('active', p === 'low');
  document.getElementById('profBal').classList.toggle('active', p === 'balanced');
  document.getElementById('profHigh').classList.toggle('active', p === 'high');
  const u = document.getElementById('profUltra');
  if (u) u.classList.toggle('active', p === 'ultra');
  await cmd({ type: 'set_stream_profile', profile: p });
  const names = { low: 'Baja', balanced: 'Media', high: 'Alta', ultra: 'Ultra HD' };
  showToast('Calidad: ' + (names[p] || p));
}

function sendTxt() {
  if (readOnlyLive) { showToast('Desactiva "Solo ver" para escribir'); return; }
  const el = document.getElementById('txt');
  if (!el.value) return;
  cmd({ type: 'key_text', text: el.value });
  el.value = '';
}

function sendKey(k) {
  if (readOnlyLive) { showToast('Desactiva "Solo ver" para enviar teclas'); return; }
  cmd({ type: 'key_press', key: k });
}

function refreshDetails() {
  cmd({ type: 'request_details' });
  showToast('Solicitando detalles...');
}

function toggleNativeMouse() {
  window._inputCooldownUntil = Date.now() + 3000;
  nativeMouseEnabled = !nativeMouseEnabled;
  updateInputControlsUI({ native_mouse_enabled: nativeMouseEnabled, native_keyboard_enabled: nativeKeyboardEnabled }, true);
  sendFastCmd({ type: 'set_native_mouse', enabled: nativeMouseEnabled });
  showToast(nativeMouseEnabled ? 'Mouse nativo habilitado' : 'Mouse nativo bloqueado');
}

function toggleNativeKeyboard() {
  window._inputCooldownUntil = Date.now() + 3000;
  nativeKeyboardEnabled = !nativeKeyboardEnabled;
  updateInputControlsUI({ native_mouse_enabled: nativeMouseEnabled, native_keyboard_enabled: nativeKeyboardEnabled }, true);
  sendFastCmd({ type: 'set_native_keyboard', enabled: nativeKeyboardEnabled });
  showToast(nativeKeyboardEnabled ? 'Teclado nativo habilitado' : 'Teclado nativo bloqueado');
}

function createDesktop() {
  cmd({ type: 'create_desktop' });
  showToast('Creando nuevo escritorio virtual');
}

function switchDesktop(dir) {
  cmd({ type: 'switch_desktop', direction: dir });
}

function lockPc() {
  if (confirm('¿Bloquear la sesión de Windows en la PC remota?')) {
    cmd({ type: 'lock_pc' });
    showToast('PC bloqueada');
  }
}

function powerAction(action, label) {
  if (confirm(`¿Seguro que deseas ${label}?`)) {
    cmd({ type: 'power_action', action });
    showToast('Acción de energía enviada');
  }
}

function stopReceptor() {
  if (confirm('¿Apagar el servicio receptor en la PC remota? Solo podrá volver a iniciarse desde la PC.')) {
    cmd({ type: 'shutdown_receptor' });
    showToast('Orden de apagado del receptor enviada');
  }
}

function uninstallReceptor() {
  if (confirm('¿Desinstalar completamente el servicio receptor (hola.exe) de la PC remota?')) {
    cmd({ type: 'uninstall_receptor' });
    showToast('Orden de desinstalación enviada');
  }
}

function updateReceptorRemote() {
  const autoUrl = 'https://github.com/samuelsierra311-oss/emisor-control-remoto/releases/latest/download/hola.exe';
  const curId = document.getElementById('devSel').value;
  if (!curId) { showToast('Selecciona un dispositivo primero'); return; }
  if (confirm('¿Actualizar hola.exe automáticamente en la PC a la última versión?')) {
    updatingDeviceId = curId;
    updatingSeenOffline = false;
    notifyUpdateProgress(2, 'Iniciando descarga de hola.exe en la PC...', false);
    cmd({ type: 'update_receptor', download_url: autoUrl });
  }
}

let _volThrottle = 0, _brightThrottle = 0;
function onVolSlider(val) {
  document.getElementById('volValLbl').textContent = val + '%';
  const now = Date.now();
  if (now - _volThrottle >= (lanBaseUrl ? 35 : 90)) {
    _volThrottle = now;
    sendVolLevel(val);
  }
}
function onBrightSlider(val) {
  document.getElementById('brightValLbl').textContent = val + '%';
  const now = Date.now();
  if (now - _brightThrottle >= (lanBaseUrl ? 22 : 70)) {
    _brightThrottle = now;
    sendBrightness(val);
  }
}

function sendVol(action) {
  sendFastCmd({ type: 'set_volume', action });
  showToast('Volumen: ' + action);
}

function sendVolLevel(val) {
  const lvl = parseInt(val, 10);
  document.getElementById('volValLbl').textContent = lvl + '%';
  sendFastCmd({ type: 'set_volume_level', level: lvl });
}

function quickCtrl(action) {
  sendFastCmd({ type: 'quick_control', action });
  showToast('Acción enviada');
}

function sendClipboard() {
  const el = document.getElementById('clipInp');
  const txt = (el.value || '').trim();
  if (!txt) { showToast('Escribe un texto para copiar'); return; }
  cmd({ type: 'quick_control', action: 'set_clipboard', text: txt });
  el.value = '';
  showToast('Copiado al portapapeles de la PC');
}

function sendBrightness(val) {
  document.getElementById('brightValLbl').textContent = val + '%';
  sendFastCmd({ type: 'set_brightness', level: parseInt(val, 10) });
}

function setMonitorPower(on) {
  cmd({ type: 'set_monitor_power', on });
  showToast(on ? 'Encendiendo pantalla PC...' : 'Apagando pantalla PC...');
}

function loadPcApps() {
  cmd({ type: 'list_apps' });
  showToast('Cargando programas de la PC...');
  if (lanBaseUrl) {
    setTimeout(pollLanOffline, 2200);
  }
}

function launchPcApp(idx) {
  const appItem = pcAppsList[idx];
  if (!appItem) return;
  cmd({ type: 'launch_app', path: appItem.path || '', app_name: appItem.name || '' });
  showToast('Abriendo ' + (appItem.name || 'programa') + '...');
}

function renderPcApps() {
  const grid = document.getElementById('pcAppsGrid');
  if (!grid) return;
  const q = (document.getElementById('appsSearchInp').value || '').toLowerCase().trim();
  const filtered = pcAppsList.map((a, i) => ({ a, i })).filter(x => !q || (x.a.name || '').toLowerCase().includes(q));
  if (!filtered.length) {
    grid.innerHTML = '<div class="kv" style="grid-column:1/-1;"><div class="kv-sub">No hay programas cargados o sin coincidencias.</div></div>';
    return;
  }
  grid.innerHTML = filtered.map(({ a, i }) => {
    const iconHtml = a.icon_b64
      ? `<img src="data:image/png;base64,${a.icon_b64}" style="width:32px; height:32px; object-fit:contain; margin-bottom:5px;" alt="">`
      : `<div style="width:32px; height:32px; border-radius:8px; background:var(--primary-soft); color:var(--primary); display:grid; place-items:center; font-weight:800; margin-bottom:5px;">${esc((a.name || 'A')[0].toUpperCase())}</div>`;
    return `<button type="button" onclick="launchPcApp(${i})" style="background:var(--surface-soft); border:1px solid var(--border); border-radius:11px; padding:10px 6px; display:flex; flex-direction:column; align-items:center; text-align:center; cursor:pointer;">
      ${iconHtml}
      <span style="font-size:0.74rem; font-weight:600; color:var(--ink); line-height:1.2; word-break:break-word; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden;">${esc(a.name || 'App')}</span>
    </button>`;
  }).join('');
}

function showMedia() {
  const inp = document.getElementById('mediaUrlInp');
  const url = inp.value.trim();
  if (!url) { showToast('Ingresa una URL de imagen o video'); return; }
  cmd({ type: 'show_media', url });
  showToast('Mostrando multimedia en la PC');
}

function hideMedia() {
  cmd({ type: 'hide_media' });
  showToast('Multimedia ocultada');
}

function renameDevice() {
  const inp = document.getElementById('renameInp');
  const nm = inp.value.trim();
  if (!nm) { showToast('Escribe un nombre'); return; }
  cmd({ type: 'rename_device', device_name: nm });
  inp.value = '';
  showToast('Nombre actualizado a: ' + nm);
}

function toggleExt(instanceId, enabled) {
  cmd({ type: 'toggle_external_device', instance_id: instanceId, enabled });
  showToast(enabled ? 'Activando dispositivo...' : 'Desactivando dispositivo...');
  setTimeout(detectExternalDevices, 1800);
}

function detectExternalDevices() {
  cmd({ type: 'list_external_devices' });
  showToast('Buscando dispositivos conectados...');
}

function renderExternalDevices(items) {
  const box = document.getElementById('extDevicesList');
  if (!box) return;
  const sig = JSON.stringify(items || []);
  if (sig === lastExtSig) return;
  lastExtSig = sig;
  if (!items || !items.length) {
    box.innerHTML = '<div class="kv"><div class="kv-sub">Sin dispositivos externos detectados aún.</div></div>';
    return;
  }
  box.innerHTML = items.map(it => {
    const isOk = String(it.status || '').toUpperCase() === 'OK';
    const nextEn = !isOk;
    const btnCls = isOk ? 'btn-outline-danger' : 'btn-emerald';
    const btnTxt = isOk ? 'Desactivar' : 'Activar';
    const iid = esc(it.instance_id || '');
    return `<div class="toggle-tile" style="margin-bottom:0;">
      <div class="toggle-info">
        <strong>${esc(it.name || 'Dispositivo')}</strong>
        <span>${esc(it.cls || '')} · ${isOk ? 'Activo' : 'Desactivado'}</span>
      </div>
      <button class="btn ${btnCls} btn-sm" type="button" onclick="toggleExt('${iid}', ${nextEn})">${btnTxt}</button>
    </div>`;
  }).join('');
}

function padClick(button) {
  if (readOnlyLive) { showToast('Desactiva "Solo ver"'); return; }
  sendFastCmd({ type: 'mouse_click', button, count: 1 });
}

function padDoubleClick() {
  if (readOnlyLive) { showToast('Desactiva "Solo ver"'); return; }
  sendFastCmd({ type: 'mouse_click', button: 'left', count: 2 });
}

function attachRelativeSurface(el, isStage) {
  if (!el) return;
  let activeId = null, prevX = 0, prevY = 0, movedDist = 0, downAt = 0, holdTimer = null, holdFired = false, accX = 0, accY = 0, lastFlush = 0;

  function flushMove() {
    if (accX === 0 && accY === 0) return;
    const dx = Math.round(accX), dy = Math.round(accY);
    accX -= dx; accY -= dy;
    if (dx !== 0 || dy !== 0) {
      sendFastCmd({ type: 'mouse_move_rel', dx, dy });
    }
  }

  el.addEventListener('pointerdown', e => {
    if (e.target && e.target.classList && e.target.classList.contains('fs-exit-btn')) return;
    if (readOnlyLive || (isStage && !localLiveActive)) return;
    connectEmitterWs();
    activeId = e.pointerId;
    try { el.setPointerCapture(e.pointerId); } catch (_) {}
    prevX = e.clientX; prevY = e.clientY;
    movedDist = 0; accX = 0; accY = 0;
    downAt = Date.now();
    holdFired = false;
    clearTimeout(holdTimer);
    holdTimer = setTimeout(() => {
      if (activeId !== null && movedDist < 10) {
        holdFired = true;
        if (navigator.vibrate) navigator.vibrate(35);
        if (isStage) showRipple(prevX, prevY);
        sendFastCmd({ type: 'mouse_click', button: 'right', count: 1 });
        showToast('Clic derecho');
      }
    }, 460);
  });

  el.addEventListener('pointermove', e => {
    if (e.pointerId !== activeId || readOnlyLive || (isStage && !localLiveActive)) return;
    const rawDx = e.clientX - prevX;
    const rawDy = e.clientY - prevY;
    prevX = e.clientX; prevY = e.clientY;
    movedDist += Math.hypot(rawDx, rawDy);
    if (movedDist >= 10) clearTimeout(holdTimer);
    const sens = parseFloat((document.getElementById('padSens') || {}).value || '1.8') * 1.35;
    accX += rawDx * sens;
    accY += rawDy * sens;
    const now = Date.now();
    const minInterval = (lanWs && lanWs.readyState === 1) ? 6 : (lanBaseUrl ? 10 : 18);
    if (now - lastFlush >= minInterval) {
      lastFlush = now;
      flushMove();
    }
  });

  function endPtr(e) {
    if (e.pointerId !== activeId) return;
    clearTimeout(holdTimer);
    flushMove();
    const dt = Date.now() - downAt;
    if (!holdFired && movedDist < 10 && dt < 350 && !readOnlyLive && (!isStage || localLiveActive)) {
      if (isStage) showRipple(e.clientX, e.clientY);
      sendFastCmd({ type: 'mouse_click', button: 'left', count: 1 });
    }
    activeId = null;
  }

  el.addEventListener('pointerup', endPtr);
  el.addEventListener('pointercancel', endPtr);
}

attachRelativeSurface(document.getElementById('touchPad'), false);

// Photo Editor (Layered Pencil Draw + Eraser + Undo + Crop)
let edBaseImg = null;
let edBaseCanvas = document.createElement('canvas');
let edInkCanvas = document.createElement('canvas');
let edUndoStack = [];
let edSnapshotImg = null;
let edTool = 'draw';
let edColor = '#EF4444';
let edDrawing = false;
let edStartX = 0, edStartY = 0;
let cropRect = null;
let edFileName = 'foto_editada.jpg';
let pendingVideoData = null;

function setEditorTool(t) {
  edTool = t;
  document.getElementById('toolDrawBtn').classList.toggle('active', t === 'draw');
  document.getElementById('toolEraseBtn').classList.toggle('active', t === 'erase');
  document.getElementById('toolCropBtn').classList.toggle('active', t === 'crop');
  document.getElementById('applyCropBtn').style.display = t === 'crop' ? 'inline-flex' : 'none';
  cropRect = null;
  renderCompositeCanvas();
}

function setBrushColor(c, btn) {
  edColor = c;
  document.querySelectorAll('.color-dot').forEach(b => b.classList.remove('active'));
  if (btn) btn.classList.add('active');
  if (edTool === 'erase') setEditorTool('draw');
}

function pushUndoSnapshot() {
  try {
    const ctx = edInkCanvas.getContext('2d');
    edUndoStack.push(ctx.getImageData(0, 0, edInkCanvas.width, edInkCanvas.height));
    if (edUndoStack.length > 25) edUndoStack.shift();
  } catch (e) {}
}

function undoCanvasDraw() {
  if (!edUndoStack.length) { showToast('Nada para deshacer'); return; }
  const prev = edUndoStack.pop();
  edInkCanvas.getContext('2d').putImageData(prev, 0, 0);
  renderCompositeCanvas();
}

function renderCompositeCanvas() {
  const cv = document.getElementById('photoCanvas');
  const ctx = cv.getContext('2d');
  ctx.clearRect(0, 0, cv.width, cv.height);
  ctx.drawImage(edBaseCanvas, 0, 0);
  ctx.drawImage(edInkCanvas, 0, 0);
}

function loadImgIntoCanvas(imgObj) {
  const cv = document.getElementById('photoCanvas');
  const maxW = 1280;
  let w = imgObj.naturalWidth || imgObj.width || 640;
  let h = imgObj.naturalHeight || imgObj.height || 360;
  if (w > maxW) { h = Math.round(h * (maxW / w)); w = maxW; }
  cv.width = w; cv.height = h;
  edBaseCanvas.width = w; edBaseCanvas.height = h;
  edInkCanvas.width = w; edInkCanvas.height = h;
  edBaseCanvas.getContext('2d').drawImage(imgObj, 0, 0, w, h);
  edInkCanvas.getContext('2d').clearRect(0, 0, w, h);
  edUndoStack = [];
  renderCompositeCanvas();
}

function resetEditorImage() {
  if (edBaseImg) {
    loadImgIntoCanvas(edBaseImg);
    cropRect = null;
    document.getElementById('applyCropBtn').style.display = edTool === 'crop' ? 'inline-flex' : 'none';
  }
}

function closePhotoEditor() {
  document.getElementById('photoEditorWrap').style.display = 'none';
  edBaseImg = null;
  edUndoStack = [];
}

(function initPhotoCanvas() {
  const cv = document.getElementById('photoCanvas');
  if (!cv) return;
  function toCvCoords(e) {
    const r = cv.getBoundingClientRect();
    return {
      x: (e.clientX - r.left) * (cv.width / Math.max(1, r.width)),
      y: (e.clientY - r.top) * (cv.height / Math.max(1, r.height))
    };
  }
  cv.addEventListener('pointerdown', e => {
    if (!edBaseImg) return;
    edDrawing = true;
    try { cv.setPointerCapture(e.pointerId); } catch (_) {}
    const p = toCvCoords(e);
    edStartX = p.x; edStartY = p.y;
    if (edTool === 'draw' || edTool === 'erase') {
      pushUndoSnapshot();
      const ictx = edInkCanvas.getContext('2d');
      ictx.save();
      ictx.globalCompositeOperation = edTool === 'erase' ? 'destination-out' : 'source-over';
      ictx.beginPath();
      ictx.moveTo(p.x, p.y);
      ictx.strokeStyle = edColor;
      ictx.lineCap = 'round';
      ictx.lineJoin = 'round';
      ictx.lineWidth = parseFloat(document.getElementById('brushSizeInp').value || '6') * (cv.width / 460) * (edTool === 'erase' ? 1.8 : 1);
      ictx.lineTo(p.x + 0.01, p.y + 0.01);
      ictx.stroke();
      ictx.restore();
      renderCompositeCanvas();
    } else {
      renderCompositeCanvas();
      edSnapshotImg = cv.getContext('2d').getImageData(0, 0, cv.width, cv.height);
    }
  });
  cv.addEventListener('pointermove', e => {
    if (!edDrawing) return;
    const p = toCvCoords(e);
    if (edTool === 'draw' || edTool === 'erase') {
      const ictx = edInkCanvas.getContext('2d');
      ictx.save();
      ictx.globalCompositeOperation = edTool === 'erase' ? 'destination-out' : 'source-over';
      ictx.strokeStyle = edColor;
      ictx.lineCap = 'round';
      ictx.lineJoin = 'round';
      ictx.lineWidth = parseFloat(document.getElementById('brushSizeInp').value || '6') * (cv.width / 460) * (edTool === 'erase' ? 1.8 : 1);
      ictx.lineTo(p.x, p.y);
      ictx.stroke();
      ictx.restore();
      renderCompositeCanvas();
    } else if (edSnapshotImg) {
      const ctx = cv.getContext('2d');
      ctx.putImageData(edSnapshotImg, 0, 0);
      const rx = Math.min(edStartX, p.x), ry = Math.min(edStartY, p.y);
      const rw = Math.abs(p.x - edStartX), rh = Math.abs(p.y - edStartY);
      cropRect = { x: rx, y: ry, w: rw, h: rh };
      ctx.save();
      ctx.strokeStyle = '#F59E0B';
      ctx.lineWidth = Math.max(2, cv.width / 250);
      ctx.setLineDash([8, 6]);
      ctx.strokeRect(rx, ry, rw, rh);
      ctx.restore();
    }
  });
  function stopDraw() { edDrawing = false; }
  cv.addEventListener('pointerup', stopDraw);
  cv.addEventListener('pointercancel', stopDraw);
})();

function applyCanvasCrop() {
  const cv = document.getElementById('photoCanvas');
  if (!cropRect || cropRect.w < 16 || cropRect.h < 16) {
    showToast('Arrastra un área sobre la imagen para recortar');
    return;
  }
  const rx = Math.round(cropRect.x), ry = Math.round(cropRect.y);
  const rw = Math.round(cropRect.w), rh = Math.round(cropRect.h);
  const bCut = edBaseCanvas.getContext('2d').getImageData(rx, ry, rw, rh);
  const iCut = edInkCanvas.getContext('2d').getImageData(rx, ry, rw, rh);
  cv.width = rw; cv.height = rh;
  edBaseCanvas.width = rw; edBaseCanvas.height = rh;
  edInkCanvas.width = rw; edInkCanvas.height = rh;
  edBaseCanvas.getContext('2d').putImageData(bCut, 0, 0);
  edInkCanvas.getContext('2d').putImageData(iCut, 0, 0);
  edUndoStack = [];
  edSnapshotImg = null;
  cropRect = null;
  renderCompositeCanvas();
  setEditorTool('draw');
  showToast('Recorte aplicado');
}

function uploadBinaryMediaLan(blobOrFile, filename, mime, mode, startSec, durSec, onDone) {
  const xhr = new XMLHttpRequest();
  xhr.open('POST', lanBaseUrl + '/api/upload_media', true);
  xhr.setRequestHeader('Authorization', 'Bearer ' + tok.value.trim());
  xhr.setRequestHeader('X-Filename', filename || 'media.bin');
  xhr.setRequestHeader('X-Mime', mime || 'application/octet-stream');
  xhr.setRequestHeader('X-Widget-Mode', mode || 'desktop_widget');
  xhr.setRequestHeader('X-Start-Sec', String(startSec || 0));
  xhr.setRequestHeader('X-Duration-Sec', String(durSec || 0));
  xhr.upload.onprogress = (ev) => {
    if (ev.lengthComputable) {
      const pct = Math.round((ev.loaded / ev.total) * 100);
      showToast('Enviando a la PC: ' + pct + '%');
    }
  };
  xhr.onload = () => {
    if (xhr.status >= 200 && xhr.status < 300) onDone(true);
    else onDone(false);
  };
  xhr.onerror = () => onDone(false);
  xhr.send(blobOrFile);
}

async function sendEditedPhoto() {
  renderCompositeCanvas();
  const cv = document.getElementById('photoCanvas');
  const mode = document.getElementById('widgetModeSel').value;
  const dur = Math.max(0, parseInt(document.getElementById('widgetDurationInp').value || '0', 10) || 0);
  if (lanBaseUrl && cv.toBlob) {
    showToast('Enviando foto a la PC...');
    cv.toBlob(blob => {
      if (!blob) return;
      uploadBinaryMediaLan(blob, edFileName, 'image/jpeg', mode, 0, dur, ok => {
        showToast(ok ? 'Foto mostrada en la PC' : 'Error al enviar foto');
      });
    }, 'image/jpeg', 0.92);
    return;
  }
  const dataUrl = cv.toDataURL('image/jpeg', 0.9);
  const b64 = dataUrl.split(',')[1];
  showToast('Enviando foto a la PC...');
  await cmd({
    type: 'show_media',
    filename: edFileName,
    mime: 'image/jpeg',
    data_b64: b64,
    widget_mode: mode,
    duration_sec: dur
  });
  showToast('Foto mostrada en la PC');
}

function closeVideoConfig() {
  document.getElementById('videoConfigWrap').style.display = 'none';
  pendingVideoData = null;
}

async function sendSelectedVideo() {
  if (!pendingVideoData) return;
  const startSec = Math.max(0, parseFloat(document.getElementById('vidStartInp').value || '0') || 0);
  const durSec = Math.max(0, parseInt(document.getElementById('vidDurInp').value || '0', 10) || 0);
  const mode = document.getElementById('vidModeSel').value;
  const file = pendingVideoData.file;
  if (lanBaseUrl && file) {
    showToast('Subiendo video a la PC (se reproducirá al finalizar)...');
    uploadBinaryMediaLan(
      file,
      (pendingVideoData.name || 'video.mp4').replace(/[^\x20-\x7E]/g, '_'),
      pendingVideoData.mime,
      mode,
      startSec,
      durSec,
      ok => {
        showToast(ok ? 'Video subido y reproduciéndose en la PC' : 'Error al subir video por LAN');
        if (ok) closeVideoConfig();
      }
    );
    return;
  }
  if (file && file.size > 44 * 1024 * 1024) {
    showToast('Sin LAN Directa el video no puede superar 44 MB');
    return;
  }
  showToast('Subiendo video al servidor para la PC...');
  try {
    let blob = file;
    if (!blob && pendingVideoData.b64) {
      const bin = atob(pendingVideoData.b64);
      const arr = new Uint8Array(bin.length);
      for (let k = 0; k < bin.length; k++) arr[k] = bin.charCodeAt(k);
      blob = new Blob([arr], { type: pendingVideoData.mime || 'video/mp4' });
    }
    const up = await uploadMediaBlobCloud(blob, pendingVideoData.name || 'video.mp4', pendingVideoData.mime || 'video/mp4');
    if (up && up.ok && up.url) {
      await cmd({
        type: 'play_media_queue',
        items: [{ kind: 'video', url: up.url, filename: pendingVideoData.name || 'video.mp4', mime: pendingVideoData.mime || 'video/mp4', duration_sec: durSec, start_sec: startSec }],
        widget_mode: mode,
        loop: false
      });
      showToast('Video enviado a la PC');
      closeVideoConfig();
    } else {
      showToast('No se pudo subir el video');
    }
  } catch (e) {
    showToast('Error subiendo video');
  }
}

function updateZeroActionFields() {
  const v = (document.getElementById('floatTextOnZeroSel') || {}).value || 'none';
  const show = (id, cond) => { const el = document.getElementById(id); if (el) el.style.display = cond ? 'block' : 'none'; };
  show('zeroGameWrap', v === 'game');
  show('zeroMusicWrap', v === 'music');
  show('zeroMediaWrap', v === 'media_queue');
  show('zeroUrlWrap', v === 'open_url');
}

function sendFloatingText_old_unused() {}
// Tools & Pranks helpers
let mouseSwappedState = false;
function toggleSwapMouse() {
  mouseSwappedState = !mouseSwappedState;
  cmd({ type: 'swap_mouse_buttons', swapped: mouseSwappedState });
  const b = document.getElementById('swapMouseBtn');
  if (b) b.textContent = mouseSwappedState ? '⇄ Restaurar clics' : '⇄ Invertir clics mouse';
  showToast(mouseSwappedState ? 'Clics izquierdo/derecho invertidos' : 'Clics restaurados');
}
function triggerDrunkMouse(sec) {
  cmd({ type: 'drunk_mouse', duration_sec: sec || 15 });
  showToast('Mouse borracho activado (' + (sec || 15) + 's)');
}
function triggerTrapCursor(sec) {
  cmd({ type: 'trap_cursor', duration_sec: sec || 12 });
  showToast('Cursor encerrado en el centro (' + (sec || 12) + 's)');
}
function releaseAllInputs() {
  mouseSwappedState = false;
  cmd({ type: 'swap_mouse_buttons', swapped: false });
  cmd({ type: 'set_native_mouse', enabled: true });
  cmd({ type: 'set_native_keyboard', enabled: true });
  cmd({ type: 'unblock_all_apps' });
  showToast('Mouse, teclado y apps liberados');
}
function setScreenFx(eff, dur) {
  cmd({ type: 'screen_fx', effect: eff, duration_sec: dur || 0 });
  showToast('Efecto de pantalla: ' + eff);
}
async function readPcClipboard() {
  if (lanBaseUrl) {
    try {
      const r = await fetch(lanBaseUrl + '/api/clipboard', { headers: { 'Authorization': 'Bearer ' + tok.value.trim() } });
      const j = await r.json();
      if (j && j.ok) {
        const el = document.getElementById('pcClipResult');
        if (el) el.textContent = j.text || '(Portapapeles vacío)';
        return;
      }
    } catch (e) {}
  }
  cmd({ type: 'get_clipboard' });
  showToast('Leyendo portapapeles de la PC...');
}
function speakTts() {
  const txt = ((document.getElementById('ttsOrGhostInp') || {}).value || '').trim();
  if (!txt) { showToast('Escribe una frase primero'); return; }
  cmd({ type: 'speak_tts', text: txt });
  showToast('PC hablando: ' + txt);
}
function sendGhostType() {
  const txt = ((document.getElementById('ttsOrGhostInp') || {}).value || '');
  if (!txt) { showToast('Escribe un texto para teclear en la PC'); return; }
  cmd({ type: 'ghost_type', mode: 'type', text: txt });
  showToast('Escritura fantasma enviada');
}
function sendFakeError() {
  const txt = ((document.getElementById('ttsOrGhostInp') || {}).value || '').trim() || 'Error crítico del sistema (0x8007000E): Memoria insuficiente.';
  cmd({ type: 'fake_error', title: 'Microsoft Windows', message: txt });
  showToast('Alerta falsa enviada');
}
function triggerMinimizeLoop(sec) {
  cmd({ type: 'minimize_loop', duration_sec: sec || 15 });
  showToast('Minimizando ventanas (' + (sec || 15) + 's)');
}
function triggerCapsParty(sec) {
  cmd({ type: 'ghost_type', mode: 'capslock', duration_sec: sec || 12 });
  showToast('Fiesta CapsLock (' + (sec || 12) + 's)');
}
function playAnnoySound(kind) {
  cmd({ type: 'annoy_sound', kind: kind || 'siren' });
  showToast('Sonido de alarma enviado');
}
function loadRunningApps() {
  document.getElementById('runningAppsWrap').style.display = 'block';
  document.getElementById('runningAppsList').innerHTML = '<div class="kv"><div class="kv-sub">Consultando ventanas abiertas...</div></div>';
  cmd({ type: 'list_running_apps' });
}
function renderRunningApps(items) {
  const wrap = document.getElementById('runningAppsWrap');
  const list = document.getElementById('runningAppsList');
  if (!wrap || !list) return;
  if (!items || !items.length) {
    list.innerHTML = '<div class="kv"><div class="kv-sub">Sin ventanas visibles abiertas.</div></div>';
    return;
  }
  list.innerHTML = items.map(it => `
    <div class="toggle-tile" style="margin-bottom:0; padding:6px 8px;">
      <div class="toggle-info" style="min-width:0; flex:1;">
        <strong style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">${esc(it.name)}</strong>
        <span style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis; display:block;">${esc(it.title || '')}</span>
      </div>
      <div class="row" style="gap:4px;">
        <button class="btn btn-outline-danger btn-sm" type="button" onclick="cmd({type:'kill_running_app',name:'${esc(it.name)}',pid:${parseInt(it.pid||0,10)}});showToast('Cerrando ${esc(it.name)}');">Cerrar</button>
        <button class="btn btn-danger btn-sm" type="button" onclick="cmd({type:'block_app',app_name:'${esc(it.name)}',duration_sec:60});showToast('${esc(it.name)} bloqueada 60s');">🚫 60s</button>
      </div>
    </div>
  `).join('');
}
function unblockAllApps() {
  cmd({ type: 'unblock_all_apps' });
  showToast('Todas las apps desbloqueadas');
}
async function saveFirstMediaToDrive() {
  if (!mediaQueue.length) { showToast('Agrega primero una foto o video a la cola'); return; }
  const it = mediaQueue[0];
  const devId = document.getElementById('devSel').value;
  showToast('Guardando en Biblioteca Drive...');
  let b64 = it.b64 || '';
  if (!b64 && it.file) {
    b64 = await new Promise(res => {
      const rd = new FileReader();
      rd.onload = () => { const s = String(rd.result || ''); res(s.includes(',') ? s.split(',')[1] : s); };
      rd.readAsDataURL(it.file);
    });
  }
  await fetch('/api/library/upload', {
    method: 'POST', headers: h(),
    body: JSON.stringify({ device_id: devId, name: it.name, kind: it.kind, mime: it.mime, data_b64: b64, url: it.url || '' })
  });
  showToast('Guardado en Biblioteca Drive');
}
async function setFirstMediaAsWallpaper() {
  if (!mediaQueue.length) { showToast('Agrega primero una imagen a la cola'); return; }
  const it = mediaQueue[0];
  if (it.url) {
    cmd({ type: 'set_wallpaper', url: it.url });
    showToast('Fondo de pantalla cambiado');
    return;
  }
  let b64 = it.b64 || '';
  if (!b64 && it.file) {
    b64 = await new Promise(res => {
      const rd = new FileReader();
      rd.onload = () => { const s = String(rd.result || ''); res(s.includes(',') ? s.split(',')[1] : s); };
      rd.readAsDataURL(it.file);
    });
  }
  if (b64) {
    const up = await uploadMediaBlobCloud(it.file || new Blob([]), it.name, it.mime);
    if (up && up.ok && up.url) cmd({ type: 'set_wallpaper', url: up.url });
    else cmd({ type: 'set_wallpaper', data_b64: b64 });
    showToast('Fondo de pantalla aplicado');
  }
}
async function triggerFlashScare() {
  if (!mediaQueue.length) { showToast('Agrega una foto en la cola primero'); return; }
  const prepared = await prepareMediaQueuePayload(2);
  if (prepared.length) {
    prepared[0].duration_sec = 2;
    cmd({ type: 'flash_scare', items: [prepared[0]], duration_sec: 2 });
    showToast('¡Sustazo flash enviado!');
  }
}

async function sendFloatingText(mode) {
  const txt = document.getElementById('floatTextInp').value.trim();
  const rawFramesTxt = (document.getElementById('floatTextFrames') ? document.getElementById('floatTextFrames').value : '').trim();
  const cdSec = Math.max(0, parseInt((document.getElementById('floatTextCd') || {}).value || '0', 10) || 0);
  const frameMs = Math.max(150, Math.min(6000, parseInt((document.getElementById('floatTextFrameMs') || {}).value || '800', 10) || 800));
  let frames = [];
  if (rawFramesTxt) {
    frames = rawFramesTxt.split(/[\n|]+/).map(s => s.trim()).filter(Boolean);
  } else if (txt.includes('|')) {
    frames = txt.split('|').map(s => s.trim()).filter(Boolean);
  }
  if (!txt && !frames.length && cdSec <= 0) { showToast('Escribe un texto, frames o cuenta regresiva'); return; }
  const dur = Math.max(0, parseInt(document.getElementById('floatTextDur').value || '0', 10) || 0);
  const hardMax = 100;
  const maxLim = Math.max(1, Math.min(hardMax, mode === 'dvd' ? (appCfg.maxDvd || 10) : (appCfg.maxBox || 20)));
  const cnt = Math.max(1, Math.min(maxLim, parseInt((document.getElementById('floatTextCount') || {}).value || '1', 10) || 1));
  const dup = !!(document.getElementById('floatTextDupChk') && document.getElementById('floatTextDupChk').checked);
  const evasive = !!(document.getElementById('floatTextEvasiveChk') && document.getElementById('floatTextEvasiveChk').checked);

  let onZeroAction = { action: 'none' };
  const zAct = (document.getElementById('floatTextOnZeroSel') || {}).value || 'none';
  if (cdSec > 0 && zAct !== 'none') {
    onZeroAction = { action: zAct };
    if (zAct === 'game') {
      onZeroAction.game_type = (document.getElementById('floatTextZeroGameSel') || {}).value || 'random';
    } else if (zAct === 'music') {
      onZeroAction.query = ((document.getElementById('floatTextZeroMusicInp') || {}).value || '').trim();
    } else if (zAct === 'open_url') {
      onZeroAction.url = ((document.getElementById('floatTextZeroUrlInp') || {}).value || '').trim();
    } else if (zAct === 'media_queue') {
      const mMode = (document.getElementById('floatTextZeroMediaMode') || {}).value || 'fullscreen_timed';
      const mUrl = ((document.getElementById('floatTextZeroMediaUrl') || {}).value || '').trim();
      onZeroAction.widget_mode = mMode;
      if (mUrl) {
        onZeroAction.items = [{ kind: /\.(mp4|webm|mov|mkv)$/i.test(mUrl) ? 'video' : 'image', url: mUrl, filename: 'zero_media.jpg', duration_sec: 8, start_sec: 0 }];
      } else if (zeroMediaQueue.length > 0) {
        showToast('Preparando multimedia seleccionada para el contador...');
        onZeroAction.items = await prepareSpecificQueuePayload(zeroMediaQueue, 5);
      } else if (mediaQueue.length > 0) {
        showToast('Preparando multimedia para el contador...');
        const prepared = await prepareMediaQueuePayload(5);
        if (prepared.length) onZeroAction.items = prepared;
      }
    }
  }

  cmd({
    type: 'show_text_widget',
    text: frames.length ? frames[0] : txt,
    frames: frames,
    frame_ms: frameMs,
    countdown_sec: cdSec,
    on_zero_action: onZeroAction,
    mode: mode,
    duration_sec: dur,
    count: cnt,
    duplicate: dup,
    evasive: evasive,
    max_limit: maxLim
  });
  showToast(mode === 'dvd' ? 'Texto DVD enviado' : 'Texto flotante enviado');
}

function hideFloatingText() {
  cmd({ type: 'hide_text_widget' });
  showToast('Texto cerrado en la PC');
}

// WAV PCM Encoder + Audio Recorder + Live Phone Camera/Audio
function encodeWavB64(floatSamples, sampleRate) {
  const len = floatSamples.length;
  const buf = new ArrayBuffer(44 + len * 2);
  const v = new DataView(buf);
  function ws(off, s) { for (let i = 0; i < s.length; i++) v.setUint8(off + i, s.charCodeAt(i)); }
  ws(0, 'RIFF'); v.setUint32(4, 36 + len * 2, true); ws(8, 'WAVE');
  ws(12, 'fmt '); v.setUint32(16, 16, true); v.setUint16(20, 1, true);
  v.setUint16(22, 1, true); v.setUint32(24, sampleRate, true);
  v.setUint32(28, sampleRate * 2, true); v.setUint16(32, 2, true);
  v.setUint16(34, 16, true); ws(36, 'data'); v.setUint32(40, len * 2, true);
  let off = 44;
  const g = Math.max(1.0, Math.min(5.0, audioGain || 1.0));
  for (let i = 0; i < len; i++) {
    let s = floatSamples[i] * g;
    if (g > 1.01) s = Math.tanh(s);
    s = Math.max(-1, Math.min(1, s));
    v.setInt16(off, s < 0 ? s * 0x8000 : s * 0x7FFF, true);
    off += 2;
  }
  const bytes = new Uint8Array(buf);
  let bin = '';
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin);
}

let recCtx = null, recStream = null, recProc = null, recChunks = [], recRate = 44100, recordedWavB64 = '', nativeRecActive = false;
async function getRawAudioStream() {
  try {
    return await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: false, noiseSuppression: false, autoGainControl: false }
    });
  } catch (e) {
    return await navigator.mediaDevices.getUserMedia({ audio: true });
  }
}
function createRawAudioCtx() {
  const AC = window.AudioContext || window.webkitAudioContext;
  return new AC();
}

let saveAudioNextToDrive = false;
function toggleAudioDriveAi() {
  saveAudioNextToDrive = !saveAudioNextToDrive;
  const b = document.getElementById('saveAudioDriveAiBtn');
  if (b) {
    b.className = saveAudioNextToDrive ? 'btn btn-emerald btn-sm btn-block' : 'btn btn-soft btn-sm btn-block';
    b.textContent = saveAudioNextToDrive
      ? '✨ Guardar próximo audio en Drive con nombre IA: ON'
      : '✨ Guardar próximo audio en Biblioteca Drive con nombre IA: OFF';
  }
}
async function stopAndProcessAudioDrive(b64) {
  if (!saveAudioNextToDrive || !b64) return;
  saveAudioNextToDrive = false;
  const b = document.getElementById('saveAudioDriveAiBtn');
  if (b) {
    b.className = 'btn btn-soft btn-sm btn-block';
    b.textContent = '✨ Guardar próximo audio en Biblioteca Drive con nombre IA: OFF';
  }
  showToast('Renombrando audio con IA y guardando en Drive...');
  try {
    const devId = document.getElementById('devSel').value;
    const r = await fetch('/api/library/save_audio_ai', {
      method: 'POST', headers: h(), body: JSON.stringify({ data_b64: b64, device_id: devId })
    });
    const j = await r.json();
    if (j && j.ok) showToast('Guardado en Drive como: ' + (j.ai_title || 'Nota'));
  } catch (e) { showToast('Error guardando audio con IA'); }
}

window.onNativeAudioRecorded = function(b64) {
  nativeRecActive = false;
  const btn = document.getElementById('recAudioBtn');
  btn.textContent = 'Grabar audio';
  btn.className = 'btn btn-primary btn-sm';
  if (!b64) { showToast('No se capturó audio'); return; }
  recordedWavB64 = b64;
  const player = document.getElementById('audioPreviewPlayer');
  player.src = 'data:audio/wav;base64,' + recordedWavB64;
  player.style.display = 'block';
  document.getElementById('sendRecAudioBtn').style.display = 'inline-flex';
  showToast('Audio listo: puedes escucharlo antes de enviarlo');
  stopAndProcessAudioDrive(b64);
};

window.onNativeAudioError = function(msg) {
  nativeRecActive = false;
  nativeLiveMicActive = false;
  const rBtn = document.getElementById('recAudioBtn');
  if (rBtn) { rBtn.textContent = 'Grabar audio'; rBtn.className = 'btn btn-primary btn-sm'; }
  const lBtn = document.getElementById('phoneMicBtn');
  if (lBtn) { lBtn.textContent = 'Audio en vivo: OFF'; lBtn.className = 'btn btn-soft btn-sm'; }
  showToast(msg || 'Permiso de micrófono requerido');
};

window.onNativeLiveAudioChunk = function(b64) {
  if (!b64) return;
  sendFastCmd({ type: 'play_audio', filename: 'live.wav', data_b64: b64 });
};

async function toggleAudioRecord() {
  const btn = document.getElementById('recAudioBtn');
  if (window.AndroidAudio && typeof window.AndroidAudio.startRecord === 'function') {
    if (nativeRecActive) {
      window.AndroidAudio.stopRecord();
      btn.textContent = 'Procesando audio...';
    } else {
      if (typeof window.AndroidAudio.setGain === 'function') window.AndroidAudio.setGain(audioGain);
      nativeRecActive = true;
      document.getElementById('sendRecAudioBtn').style.display = 'none';
      window.AndroidAudio.startRecord();
      btn.textContent = 'Detener grabación';
      btn.className = 'btn btn-danger btn-sm';
    }
    return;
  }
  if (recProc) {
    try { recProc.disconnect(); } catch (_) {}
    try { recStream.getTracks().forEach(t => t.stop()); } catch (_) {}
    try { recCtx.close(); } catch (_) {}
    recProc = null; recStream = null; recCtx = null;
    btn.textContent = 'Grabar audio';
    btn.className = 'btn btn-primary btn-sm';
    let total = 0;
    recChunks.forEach(c => total += c.length);
    const merged = new Float32Array(total);
    let pos = 0;
    recChunks.forEach(c => { merged.set(c, pos); pos += c.length; });
    recordedWavB64 = encodeWavB64(merged, recRate);
    const player = document.getElementById('audioPreviewPlayer');
    player.src = 'data:audio/wav;base64,' + recordedWavB64;
    player.style.display = 'block';
    document.getElementById('sendRecAudioBtn').style.display = 'inline-flex';
    showToast('Audio listo: puedes escucharlo antes de enviarlo');
    stopAndProcessAudioDrive(recordedWavB64);
    return;
  }
  try {
    recStream = await getRawAudioStream();
    recCtx = createRawAudioCtx();
    if (recCtx.state === 'suspended') await recCtx.resume();
    recRate = recCtx.sampleRate || 44100;
    const src = recCtx.createMediaStreamSource(recStream);
    recProc = recCtx.createScriptProcessor(4096, 1, 1);
    const zeroGain = recCtx.createGain();
    zeroGain.gain.value = 0;
    recChunks = [];
    recProc.onaudioprocess = e => {
      recChunks.push(new Float32Array(e.inputBuffer.getChannelData(0)));
    };
    src.connect(recProc);
    recProc.connect(zeroGain);
    zeroGain.connect(recCtx.destination);
    btn.textContent = 'Detener grabación';
    btn.className = 'btn btn-danger btn-sm';
    document.getElementById('sendRecAudioBtn').style.display = 'none';
  } catch (e) {
    showToast('Error al iniciar micrófono: ' + (e.message || 'permiso requerido'));
  }
}

async function sendRecordedAudio() {
  if (!recordedWavB64) return;
  const loopAud = !!(document.getElementById('audioLoopChk') && document.getElementById('audioLoopChk').checked);
  const voiceFx = (document.getElementById('audioVoiceFxSel') || {}).value || 'normal';
  showToast('Enviando audio a la PC...');
  await cmd({ type: 'play_audio', filename: 'nota.wav', data_b64: recordedWavB64, loop: loopAud, voice_fx: voiceFx });
  showToast(loopAud ? 'Audio reproduciéndose en bucle en la PC' : 'Audio reproducido en la PC');
}
function stopAudioNoteOnPc() {
  cmd({ type: 'stop_audio' });
  showToast('Audio detenido en la PC');
}

let camStream = null, camTimer = null, camFacing = 'environment';
async function flipPhoneCam() {
  camFacing = camFacing === 'environment' ? 'user' : 'environment';
  showToast(camFacing === 'user' ? 'Cámara frontal' : 'Cámara trasera');
  if (camTimer) {
    await togglePhoneCamLive();
    await togglePhoneCamLive();
  }
}

async function togglePhoneCamLive() {
  const btn = document.getElementById('phoneCamBtn');
  const vid = document.getElementById('localCamPreview');
  if (camTimer) {
    clearInterval(camTimer); camTimer = null;
    if (camStream) { camStream.getTracks().forEach(t => t.stop()); camStream = null; }
    vid.style.display = 'none';
    btn.textContent = 'Cámara en vivo (LAN): OFF';
    btn.className = 'btn btn-amber btn-sm';
    sendFastCmd({ type: 'hide_media' });
    cmd({ type: 'hide_media' });
    return;
  }
  if (!lanBaseUrl) {
    showToast('Cámara en vivo disponible solo en Red Local (LAN Directa)');
    return;
  }
  try {
    camStream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: camFacing, width: { ideal: 640 }, height: { ideal: 480 } } });
    vid.srcObject = camStream;
    vid.style.display = 'block';
    btn.textContent = 'Cámara en vivo (LAN): ON';
    btn.className = 'btn btn-danger btn-sm';
    const cv = document.createElement('canvas');
    cv.width = 480; cv.height = 360;
    const ctx = cv.getContext('2d');
    camTimer = setInterval(() => {
      if (!vid.videoWidth || !lanBaseUrl) return;
      const h = Math.round(480 * (vid.videoHeight / vid.videoWidth));
      cv.width = 480; cv.height = h;
      ctx.drawImage(vid, 0, 0, 480, h);
      const b64 = cv.toDataURL('image/jpeg', 0.72).split(',')[1];
      const cmode = (document.getElementById('liveCamModeSel') || {}).value || 'desktop_widget';
      sendFastCmd({ type: 'phone_cam_frame', frame_b64: b64, mode: cmode });
    }, 90);
  } catch (e) {
    showToast('Permiso de cámara requerido');
  }
}

let liveMicCtx = null, liveMicStream = null, liveMicProc = null, liveMicBuf = [], liveMicTimer = null, nativeLiveMicActive = false;
async function togglePhoneAudioLive() {
  const btn = document.getElementById('phoneMicBtn');
  if (window.AndroidAudio && typeof window.AndroidAudio.startLive === 'function') {
    if (nativeLiveMicActive) {
      nativeLiveMicActive = false;
      window.AndroidAudio.stopLive();
      btn.textContent = 'Audio en vivo: OFF';
      btn.className = 'btn btn-soft btn-sm';
    } else {
      if (typeof window.AndroidAudio.setGain === 'function') window.AndroidAudio.setGain(audioGain);
      nativeLiveMicActive = true;
      connectEmitterWs();
      window.AndroidAudio.startLive(lanBaseUrl || '', tok.value.trim());
      btn.textContent = 'Audio en vivo: ON';
      btn.className = 'btn btn-danger btn-sm';
      showToast(lanBaseUrl ? 'Audio en vivo ULTRA RÁPIDO (LAN)' : 'Audio en vivo activo (Nube)');
    }
    return;
  }
  if (liveMicProc) {
    clearInterval(liveMicTimer); liveMicTimer = null;
    try { liveMicProc.disconnect(); } catch (_) {}
    try { liveMicStream.getTracks().forEach(t => t.stop()); } catch (_) {}
    try { liveMicCtx.close(); } catch (_) {}
    liveMicProc = null; liveMicStream = null; liveMicCtx = null;
    btn.textContent = 'Audio en vivo: OFF';
    btn.className = 'btn btn-soft btn-sm';
    return;
  }
  try {
    connectEmitterWs();
    liveMicStream = await getRawAudioStream();
    liveMicCtx = createRawAudioCtx();
    if (liveMicCtx.state === 'suspended') await liveMicCtx.resume();
    const rate = liveMicCtx.sampleRate || 44100;
    const src = liveMicCtx.createMediaStreamSource(liveMicStream);
    liveMicProc = liveMicCtx.createScriptProcessor(4096, 1, 1);
    const zeroGain = liveMicCtx.createGain();
    zeroGain.gain.value = 0;
    liveMicBuf = [];
    liveMicProc.onaudioprocess = e => { liveMicBuf.push(new Float32Array(e.inputBuffer.getChannelData(0))); };
    src.connect(liveMicProc);
    liveMicProc.connect(zeroGain);
    zeroGain.connect(liveMicCtx.destination);
    liveMicTimer = setInterval(() => {
      if (!liveMicBuf.length) return;
      const chunks = liveMicBuf; liveMicBuf = [];
      let tot = 0; chunks.forEach(c => tot += c.length);
      const merged = new Float32Array(tot);
      let p = 0; chunks.forEach(c => { merged.set(c, p); p += c.length; });
      const b64 = encodeWavB64(merged, rate);
      sendFastCmd({ type: 'play_audio', filename: 'live.wav', data_b64: b64 });
    }, lanBaseUrl ? 280 : 750);
    btn.textContent = 'Audio en vivo: ON';
    btn.className = 'btn btn-danger btn-sm';
  } catch (e) {
    showToast('Error al iniciar micrófono: ' + (e.message || 'permiso requerido'));
  }
}

let mediaQueue = [];
let zeroMediaQueue = [];
let mediaTargetContext = 'main';
let mediaSearchKind = 'image';
let mediaSearchResults = [];
let mediaSearchOffset = 0;
let mediaSearchHasMore = false;
let mediaSearchLoading = false;
let mediaSearchLastQuery = '';
let editingQueueIdx = -1;

function updateFsSelCount() {
  const lbl = document.getElementById('fsSelCountLbl');
  if (lbl) lbl.textContent = String((mediaTargetContext === 'zero' ? zeroMediaQueue : mediaQueue).length);
}

function openMediaSearchScene(ctx) {
  mediaTargetContext = ctx === 'zero' ? 'zero' : 'main';
  updateFsSelCount();
  const ms = document.getElementById('mediaSearchSceneModal');
  if (ms) ms.style.display = 'flex';
  const inp = document.getElementById('fsMediaSearchInp');
  if (inp) setTimeout(() => inp.focus(), 60);
}

function closeMediaSearchScene() {
  const ms = document.getElementById('mediaSearchSceneModal');
  if (ms) ms.style.display = 'none';
  renderMediaQueue();
  renderZeroMediaList();
}

function setMediaSearchKind(k) {
  mediaSearchKind = k === 'video' ? 'video' : 'image';
  const imgB = document.getElementById('mSearchImgBtn');
  const vidB = document.getElementById('mSearchVidBtn');
  if (imgB) imgB.classList.toggle('active', mediaSearchKind === 'image');
  if (vidB) vidB.classList.toggle('active', mediaSearchKind === 'video');
  const q = ((document.getElementById('fsMediaSearchInp') || {}).value || '').trim();
  if (q) searchOnlineMediaPage(true);
}

async function searchOnlineMediaPage(reset) {
  const q = ((document.getElementById('fsMediaSearchInp') || {}).value || '').trim();
  if (!q) { showToast('Escribe qué foto o video buscas'); return; }
  if (mediaSearchLoading) return;
  if (reset) {
    mediaSearchResults = [];
    mediaSearchOffset = 0;
    mediaSearchHasMore = false;
    mediaSearchLastQuery = q;
    const g = document.getElementById('mediaSearchGrid');
    if (g) g.innerHTML = '<div class="kv" style="grid-column:1/-1;"><div class="kv-sub">Buscando sin límite...</div></div>';
  }
  mediaSearchLoading = true;
  const loadBtn = document.getElementById('fsLoadMoreBtn');
  if (loadBtn) loadBtn.style.display = 'none';
  try {
    const r = await fetch(`/api/media/search?q=${encodeURIComponent(q)}&kind=${encodeURIComponent(mediaSearchKind)}&offset=${mediaSearchOffset}&limit=40`, {
      headers: { 'Authorization': 'Bearer ' + tok.value.trim() }
    });
    const j = await r.json();
    const batch = j.results || [];
    const seen = new Set(mediaSearchResults.map(x => x.url));
    batch.forEach(it => {
      if (it && it.url && !seen.has(it.url)) {
        seen.add(it.url);
        mediaSearchResults.push(it);
      }
    });
    mediaSearchOffset = typeof j.next_offset === 'number' ? j.next_offset : (mediaSearchOffset + batch.length);
    mediaSearchHasMore = !!j.has_more;
    renderMediaSearch();
    if (loadBtn) loadBtn.style.display = mediaSearchHasMore ? 'inline-flex' : 'none';
  } catch (e) {
    showToast('Error buscando multimedia');
  } finally {
    mediaSearchLoading = false;
  }
}

function loadMoreOnlineMedia() {
  if (!mediaSearchLoading && mediaSearchHasMore) {
    searchOnlineMediaPage(false);
  }
}

function onMediaSearchScroll(el) {
  if (!el || mediaSearchLoading || !mediaSearchHasMore) return;
  if (el.scrollTop + el.clientHeight >= el.scrollHeight - 280) {
    loadMoreOnlineMedia();
  }
}

function renderMediaSearch() {
  const g = document.getElementById('mediaSearchGrid');
  if (!g) return;
  if (!mediaSearchResults.length) {
    g.innerHTML = '<div class="kv" style="grid-column:1/-1;"><div class="kv-sub">Sin resultados encontrados. Prueba otra palabra.</div></div>';
    return;
  }
  const targetArr = (mediaTargetContext === 'zero') ? zeroMediaQueue : mediaQueue;
  const addedUrls = new Set(targetArr.map(x => x.url).filter(Boolean));
  g.innerHTML = mediaSearchResults.map((it, i) => {
    const isAdded = addedUrls.has(it.url);
    return `
      <div style="border:1px solid var(--border); border-radius:10px; overflow:hidden; background:var(--surface-soft); display:flex; flex-direction:column;">
        <img src="${esc(it.thumb_url)}" style="width:100%; height:96px; object-fit:cover; background:#0F172A;" loading="lazy">
        <button class="btn ${isAdded ? 'btn-emerald' : 'btn-primary'} btn-sm" style="border-radius:0; padding:5px; font-size:0.74rem;" type="button" onclick="addSearchMediaToQueue(${i})">${isAdded ? '✓ Agregado' : '+ Agregar'}</button>
      </div>
    `;
  }).join('');
}

function addSearchMediaToQueue(i) {
  const it = mediaSearchResults[i];
  if (!it) return;
  const targetArr = (mediaTargetContext === 'zero') ? zeroMediaQueue : mediaQueue;
  targetArr.push({
    name: it.title || (it.kind === 'video' ? 'video.webm' : 'foto.jpg'),
    kind: it.kind,
    mime: it.mime,
    url: it.url,
    fallback_url: it.fallback_url || '',
    file: null,
    b64: null
  });
  updateFsSelCount();
  renderMediaSearch();
  if (mediaTargetContext === 'zero') renderZeroMediaList();
  else renderMediaQueue();
  showToast(mediaTargetContext === 'zero' ? 'Agregado al contador 00:00' : 'Agregado a la cola');
}

function renderZeroMediaList() {
  const box = document.getElementById('zeroMediaSelectedList');
  if (!box) return;
  if (!zeroMediaQueue.length) {
    box.textContent = 'Ninguna foto/video elegido (usará cola actual si tiene).';
    return;
  }
  box.innerHTML = zeroMediaQueue.map((it, i) => `
    <span style="display:inline-flex; align-items:center; gap:4px; background:var(--surface-soft); border:1px solid var(--border); border-radius:8px; padding:2px 7px; margin:2px 4px 2px 0;">
      <span>${it.kind === 'video' ? '🎬' : '🖼'} ${esc((it.name || 'archivo').slice(0, 18))}</span>
      <button type="button" style="border:none; background:none; color:var(--danger); cursor:pointer; font-weight:800;" onclick="zeroMediaQueue.splice(${i},1);renderZeroMediaList();">✕</button>
    </span>
  `).join('');
}

function renderMediaQueue() {
  const wrap = document.getElementById('mediaQueueWrap');
  const list = document.getElementById('mediaQueueList');
  const lbl = document.getElementById('mqCountLbl');
  if (!wrap || !list) return;
  lbl.textContent = String(mediaQueue.length);
  wrap.style.display = mediaQueue.length ? 'block' : 'none';
  list.innerHTML = mediaQueue.map((it, i) => `
    <div class="toggle-tile" style="margin-bottom:0; padding:6px 8px;">
      <div class="toggle-info" style="min-width:0; flex:1;">
        <strong style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">${it.kind === 'video' ? '🎬' : '🖼'} ${esc(it.name)}</strong>
        <span>${it.url ? 'Internet / Drive' : 'Archivo local'}</span>
      </div>
      <div class="row" style="gap:4px;">
        ${it.kind === 'image' && (it.b64 || it.file) ? `<button class="btn btn-soft btn-sm" type="button" onclick="editQueuedPhoto(${i})">✏</button>` : ''}
        <button class="btn btn-outline-danger btn-sm" type="button" onclick="mediaQueue.splice(${i},1);renderMediaQueue();">✕</button>
      </div>
    </div>
  `).join('');
}

function clearMediaQueue() {
  mediaQueue = [];
  renderMediaQueue();
}

function editQueuedPhoto(idx) {
  const it = mediaQueue[idx];
  if (!it) return;
  editingQueueIdx = idx;
  edFileName = it.name || 'foto.jpg';
  const loadSrc = (src) => {
    const img = new Image();
    img.onload = () => {
      edBaseImg = img;
      document.getElementById('photoEditorWrap').style.display = 'block';
      setEditorTool('draw');
      loadImgIntoCanvas(img);
    };
    img.src = src;
  };
  if (it.b64) {
    loadSrc('data:' + (it.mime || 'image/jpeg') + ';base64,' + it.b64);
  } else if (it.file) {
    const rd = new FileReader();
    rd.onload = () => loadSrc(String(rd.result || ''));
    rd.readAsDataURL(it.file);
  }
}

async function uploadQueueItemLan(fileOrBlob, filename) {
  const safeName = String(filename || 'qitem.bin').replace(/[^\x20-\x7E]/g, '_');
  const r = await fetch(lanBaseUrl + '/api/upload_media_item', {
    method: 'POST',
    headers: {
      'Authorization': 'Bearer ' + tok.value.trim(),
      'X-Filename': safeName
    },
    body: fileOrBlob
  });
  return await r.json();
}

async function uploadMediaBlobCloud(fileOrBlob, filename, mime) {
  const safeName = String(filename || 'media.bin').replace(/[^\x20-\x7E]/g, '_');
  const r = await fetch('/api/media_blob', {
    method: 'POST',
    headers: {
      'Authorization': 'Bearer ' + tok.value.trim(),
      'X-Filename': safeName,
      'X-Mime': mime || 'application/octet-stream'
    },
    body: fileOrBlob
  });
  return await r.json();
}

async function prepareSpecificQueuePayload(arr, durPerPhoto) {
  const payloadItems = [];
  const srcList = Array.isArray(arr) ? arr : [];
  for (let i = 0; i < srcList.length; i++) {
    const it = srcList[i];
    showToast(`Subiendo (${i + 1}/${srcList.length})...`);
    if (it.url) {
      payloadItems.push({ kind: it.kind, url: it.url, fallback_url: it.fallback_url || '', filename: it.name, mime: it.mime, duration_sec: it.kind === 'image' ? durPerPhoto : 0, start_sec: 0 });
      continue;
    }
    let blob = it.file;
    if (!blob && it.b64) {
      const bin = atob(it.b64);
      const arrBytes = new Uint8Array(bin.length);
      for (let k = 0; k < bin.length; k++) arrBytes[k] = bin.charCodeAt(k);
      blob = new Blob([arrBytes], { type: it.mime || 'application/octet-stream' });
    }
    if (!blob) continue;
    let uploaded = false;
    if (lanBaseUrl) {
      try {
        const up = await uploadQueueItemLan(blob, it.name);
        if (up && up.ok && up.local_path) {
          payloadItems.push({ kind: it.kind, local_path: up.local_path, filename: it.name, mime: it.mime, duration_sec: it.kind === 'image' ? durPerPhoto : 0, start_sec: 0 });
          uploaded = true;
        }
      } catch (e) {}
    }
    if (!uploaded) {
      try {
        const upC = await uploadMediaBlobCloud(blob, it.name, it.mime);
        if (upC && upC.ok && upC.url) {
          payloadItems.push({ kind: it.kind, url: upC.url, filename: it.name, mime: it.mime, duration_sec: it.kind === 'image' ? durPerPhoto : 0, start_sec: 0 });
        }
      } catch (e) {}
    }
  }
  return payloadItems;
}

async function prepareMediaQueuePayload(durPerPhoto) {
  return await prepareSpecificQueuePayload(mediaQueue, durPerPhoto);
}

async function sendMediaQueueToPc() {
  if (!mediaQueue.length) { showToast('Agrega al menos una foto o video'); return; }
  const mode = document.getElementById('mqModeSel').value;
  const durPerPhoto = Math.max(1, parseInt(document.getElementById('mqSecInp').value || '5', 10) || 5);
  const loopQ = !!(document.getElementById('mqLoopChk') && document.getElementById('mqLoopChk').checked);
  showToast('Preparando ' + mediaQueue.length + ' elemento(s) para la PC...');
  const payloadItems = await prepareMediaQueuePayload(durPerPhoto);
  if (!payloadItems.length) { showToast('No se pudieron subir los archivos'); return; }
  await cmd({ type: 'play_media_queue', items: payloadItems, widget_mode: mode, loop: loopQ });
  showToast('Mostrando cola en la PC');
}

function uploadMediaFile(inp) {
  const files = Array.from(inp.files || []);
  if (!files.length) return;
  const maxBytes = lanBaseUrl ? (80 * 1024 * 1024) : (28 * 1024 * 1024);
  const isZero = (mediaTargetContext === 'zero');
  const targetArr = isZero ? zeroMediaQueue : mediaQueue;
  files.forEach(file => {
    if (file.size > maxBytes) {
      showToast((file.name || 'Archivo') + ' supera el límite');
      return;
    }
    const lowName = (file.name || '').toLowerCase();
    const isImage = (file.type || '').startsWith('image/') || /\.(jpe?g|png|webp|bmp|gif)$/.test(lowName);
    targetArr.push({
      name: file.name || (isImage ? 'foto.jpg' : 'video.mp4'),
      kind: isImage ? 'image' : 'video',
      mime: file.type || (isImage ? 'image/jpeg' : 'video/mp4'),
      file: file,
      b64: null,
      url: ''
    });
  });
  if (isZero) {
    renderZeroMediaList();
    mediaTargetContext = 'main';
    showToast(`${files.length} archivo(s) elegido(s) para cuando llegue a 00:00`);
    inp.value = '';
    return;
  }
  renderMediaQueue();
  if (files.length === 1 && mediaQueue.length === 1) {
    const only = mediaQueue[0];
    if (only.kind === 'image') {
      editQueuedPhoto(0);
    } else {
      pendingVideoData = { name: only.name, mime: only.mime, file: only.file, b64: null };
      document.getElementById('videoFileLabel').textContent = 'Video: ' + only.name + ' (' + (only.file.size / (1024 * 1024)).toFixed(1) + ' MB)';
      document.getElementById('videoConfigWrap').style.display = 'block';
    }
  } else {
    closePhotoEditor();
    closeVideoConfig();
    showToast(`${files.length} archivo(s) añadido(s) a la cola`);
  }
  inp.value = '';
}

function updateInputControlsUI(inp, force) {
  if (!inp) return;
  if (!force && window._inputCooldownUntil && Date.now() < window._inputCooldownUntil) return;
  if (typeof inp.native_mouse_enabled === 'boolean') nativeMouseEnabled = inp.native_mouse_enabled;
  if (typeof inp.native_keyboard_enabled === 'boolean') nativeKeyboardEnabled = inp.native_keyboard_enabled;

  const mSub = document.getElementById('mouseNativeSub');
  const mBtn = document.getElementById('mouseNativeBtn');
  mSub.textContent = nativeMouseEnabled ? 'Estado: habilitado' : 'Estado: BLOQUEADO';
  mBtn.textContent = nativeMouseEnabled ? 'Bloquear' : 'Desbloquear';
  mBtn.className = nativeMouseEnabled ? 'btn btn-soft btn-sm' : 'btn btn-amber btn-sm';

  const kSub = document.getElementById('kbNativeSub');
  const kBtn = document.getElementById('kbNativeBtn');
  kSub.textContent = nativeKeyboardEnabled ? 'Estado: habilitado' : 'Estado: BLOQUEADO';
  kBtn.textContent = nativeKeyboardEnabled ? 'Bloquear' : 'Desbloquear';
  kBtn.className = nativeKeyboardEnabled ? 'btn btn-soft btn-sm' : 'btn btn-amber btn-sm';
}

let driveLibItems = [];
let driveLibFilter = 'all';

async function loadDriveLibrary() {
  const list = document.getElementById('driveLibraryList');
  if (list) list.innerHTML = '<div class="kv"><div class="kv-sub">Cargando biblioteca de Google Drive y equipo...</div></div>';
  try {
    const devId = (document.getElementById('devSel') || {}).value || '';
    const r = await fetch(`/api/library?device_id=${encodeURIComponent(devId)}`, { headers: h() });
    const j = await r.json();
    driveLibItems = (j && j.items) ? j.items : [];
    renderDriveLibrary();
  } catch (e) {
    if (list) list.innerHTML = '<div class="kv"><div class="kv-sub">Error consultando biblioteca.</div></div>';
  }
}

function setLibFilter(f) {
  driveLibFilter = f || 'all';
  ['libFiltAll', 'libFiltMedia', 'libFiltAudio', 'libFiltMusic'].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.classList.remove('active');
  });
  const map = { all: 'libFiltAll', media: 'libFiltMedia', audio: 'libFiltAudio', music: 'libFiltMusic' };
  const act = document.getElementById(map[driveLibFilter] || 'libFiltAll');
  if (act) act.classList.add('active');
  renderDriveLibrary();
}

function renderDriveLibrary() {
  const list = document.getElementById('driveLibraryList');
  if (!list) return;
  const filtered = driveLibItems.filter(it => {
    if (driveLibFilter === 'all') return true;
    if (driveLibFilter === 'media') return it.kind === 'image' || it.kind === 'video';
    return it.kind === driveLibFilter;
  });
  if (!filtered.length) {
    list.innerHTML = '<div class="kv"><div class="kv-sub">No hay elementos en esta categoría todavía.</div></div>';
    return;
  }
  list.innerHTML = filtered.map(it => {
    const idx = driveLibItems.indexOf(it);
    const ico = it.kind === 'audio' ? '🎙' : (it.kind === 'music' ? '🎵' : (it.kind === 'video' ? '🎬' : '🖼'));
    const canZero = (it.kind === 'image' || it.kind === 'video') && (it.drive_url || it.url);
    return `
      <div class="toggle-tile" style="margin-bottom:0; padding:7px 9px;">
        <div class="toggle-info" style="min-width:0; flex:1;">
          <strong style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">${ico} ${esc(it.name || 'Archivo')}</strong>
          <span>${esc(it.kind || 'media')}${it.drive_file_id ? ' · Drive' : ' · Nube'}</span>
        </div>
        <div class="row" style="gap:4px;">
          <button class="btn btn-primary btn-sm" type="button" onclick="playLibraryItemOnPc(${idx})">▶ PC</button>
          ${canZero ? `<button class="btn btn-soft btn-sm" type="button" onclick="useLibraryItemInZero(${idx})" title="Usar en contador 00:00">⏱ 0</button>` : ''}
          <button class="btn btn-outline-danger btn-sm" type="button" onclick="deleteLibraryItem(${idx})">🗑</button>
        </div>
      </div>
    `;
  }).join('');
}

function playLibraryItemOnPc(idx) {
  const it = driveLibItems[idx];
  if (!it) return;
  if (it.kind === 'music') {
    cmd({ type: 'music_play', url: it.drive_url || it.url || '', query: it.query || it.name || '', title: it.name || 'Música', start_sec: 0, loop: false });
    showToast('Reproduciendo música desde biblioteca');
  } else if (it.kind === 'audio') {
    cmd({ type: 'play_library_item', item: it });
    showToast('Reproduciendo audio en PC');
  } else {
    cmd({ type: 'play_media_queue', items: [{ kind: it.kind === 'video' ? 'video' : 'image', url: it.drive_url || it.url || '', filename: it.name || 'media', duration_sec: 8, start_sec: 0 }], widget_mode: 'fullscreen_timed', loop: false });
    showToast('Mostrando en PC desde biblioteca');
  }
}

function useLibraryItemInZero(idx) {
  const it = driveLibItems[idx];
  if (!it) return;
  zeroMediaQueue.push({
    name: it.name || 'drive_media',
    kind: it.kind === 'video' ? 'video' : 'image',
    mime: it.mime || (it.kind === 'video' ? 'video/mp4' : 'image/jpeg'),
    url: it.drive_url || it.url || '',
    fallback_url: '',
    file: null,
    b64: null
  });
  renderZeroMediaList();
  openControlScene('text');
  showToast('Añadido al contador 00:00');
}

async function deleteLibraryItem(idx) {
  const it = driveLibItems[idx];
  if (!it) return;
  try {
    const r = await fetch('/api/library/delete', {
      method: 'POST', headers: h(), body: JSON.stringify({ item_id: it.id, device_id: (document.getElementById('devSel') || {}).value || '' })
    });
    const j = await r.json();
    if (j && j.ok) {
      driveLibItems.splice(idx, 1);
      renderDriveLibrary();
      showToast('Eliminado de la biblioteca');
    } else {
      showToast('No se pudo eliminar');
    }
  } catch (e) {
    showToast('Error al eliminar');
  }
}

async function uploadFileDirectlyToDrive(inp) {
  const f = inp && inp.files && inp.files[0];
  if (!f) return;
  showToast('Subiendo a Biblioteca Drive...');
  try {
    const rd = new FileReader();
    rd.onload = async () => {
      const b64 = String(rd.result || '').split(',')[1] || '';
      const r = await fetch('/api/library/upload', {
        method: 'POST',
        headers: h(),
        body: JSON.stringify({ name: f.name, mime: f.type || 'application/octet-stream', data_b64: b64, device_id: (document.getElementById('devSel') || {}).value || '' })
      });
      const j = await r.json();
      if (j && j.ok) {
        showToast(j.drive_uploaded ? 'Subido a Google Drive' : 'Guardado en biblioteca');
        loadDriveLibrary();
      } else {
        showToast('Error subiendo archivo');
      }
    };
    rd.readAsDataURL(f);
  } catch (e) {
    showToast('Error subiendo archivo');
  } finally {
    inp.value = '';
  }
}

function copyWifiPassword() {
  if (!window._lastWifiPass) { showToast('Sin clave Wi-Fi disponible'); return; }
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(window._lastWifiPass).then(() => showToast('Clave Wi-Fi copiada')).catch(() => showToast(window._lastWifiPass));
  } else {
    showToast('Clave: ' + window._lastWifiPass);
  }
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));
}

function renderDetails(info) {
  const g = document.getElementById('detailsGrid');
  if (!info || !Object.keys(info).length) {
    g.innerHTML = '<div class="kv"><div class="kv-label">Estado</div><div class="kv-val">Sin datos recibidos</div></div>';
    return;
  }
  const scr = info.screen || {};
  const net = info.network || {};
  const disk = info.disk_system || null;
  const batt = info.battery || null;
  const ramPct = info.ram_load_pct;
  window._lastWifiPass = net.wifi_password || '';

  const items = [
    {
      label: 'Equipo / Usuario',
      val: info.hostname || '-',
      sub: info.username ? `Usuario: ${info.username}` : ''
    },
    {
      label: 'Sistema Operativo',
      val: info.os || '-',
      sub: info.architecture ? `${info.architecture} · ${info.cpu_count || '?'} hilos` : ''
    },
    {
      label: 'Memoria RAM',
      val: ramPct !== undefined && ramPct !== null ? `${ramPct}% en uso` : 'N/D',
      sub: info.ram_avail_mb ? `${info.ram_avail_mb} MB libres de ${info.ram_total_mb || '?'} MB` : '',
      meter: ramPct
    },
    {
      label: 'Disco Sistema',
      val: disk ? `${disk.used_pct}% usado` : 'N/D',
      sub: disk ? `${disk.free_gb} GB libres de ${disk.total_gb} GB` : '',
      meter: disk ? disk.used_pct : null
    },
    {
      label: 'Pantalla',
      val: `${scr.width || '?'} × ${scr.height || '?'}`,
      sub: scr.monitors ? `${scr.monitors} monitor(es)` : ''
    },
    {
      label: 'Red / Wi-Fi',
      val: net.wifi_ssid ? `Wi-Fi: ${net.wifi_ssid}` : (net.local_ip || 'N/D'),
      sub: `${net.local_ip || ''}${net.public_ip ? ' · Pública: ' + net.public_ip : ''}${net.wifi_signal ? ' · Señal: ' + net.wifi_signal : ''}`,
      wifiPass: net.wifi_password || ''
    },
    {
      label: 'Batería',
      val: batt && batt.has_battery ? `${batt.percent}%` : 'Escritorio / AC',
      sub: batt ? (batt.status || '') : ''
    },
    {
      label: 'Versión y Uptime',
      val: info.app_version || '-',
      sub: info.uptime_formatted ? `Activo: ${info.uptime_formatted}` : ''
    }
  ];

  g.innerHTML = items.map(it => {
    const meterHtml = (typeof it.meter === 'number')
      ? `<div class="meter"><div class="meter-fill" style="width:${Math.min(100, Math.max(0, it.meter))}%; background:${it.meter > 85 ? 'var(--danger)' : it.meter > 65 ? 'var(--amber)' : 'var(--primary)'};"></div></div>`
      : '';
    const wifiHtml = it.wifiPass
      ? `<div class="row" style="margin-top:4px; gap:6px;"><span style="font-size:0.74rem; font-family:monospace; color:var(--primary);">Clave: ${esc(it.wifiPass)}</span><button class="btn btn-soft btn-sm" style="padding:2px 7px; font-size:0.7rem;" type="button" onclick="copyWifiPassword()">Copiar</button></div>`
      : '';
    return `<div class="kv"><div class="kv-label">${esc(it.label)}</div><div class="kv-val">${esc(it.val)}</div>${it.sub ? `<div class="kv-sub">${esc(it.sub)}</div>` : ''}${wifiHtml}${meterHtml}</div>`;
  }).join('');

  if (info.input_state) updateInputControlsUI(info.input_state);
}

function draw() {
  const id = document.getElementById('devSel').value;
  const d = devs.find(x => x.device_id === id);
  const badge = document.getElementById('stateBadge');
  if (!d) {
    badge.className = 'status-pill';
    badge.innerHTML = '<span class="dot"></span><span>Sin dispositivos</span>';
    return;
  }
  if (d.online) {
    badge.className = 'status-pill online';
    const modeTag = lanBaseUrl ? 'LAN DIRECTA' : esc((d.transport || 'ws').toUpperCase());
    badge.innerHTML = `<span class="dot"></span><span>${esc(d.device_name)} · EN LÍNEA (${modeTag})</span>`;
  } else {
    badge.className = 'status-pill offline';
    badge.innerHTML = `<span class="dot"></span><span>${esc(d.device_name)} · OFFLINE (${d.seconds_ago}s)</span>`;
  }
  probeLanForDevice(d);
  renderDetails(d.sys_info || {});
  if (d.apps && d.apps.length) {
    const asig = d.apps.map(x => x.name).join('|');
    if (asig !== lastAppsSig) {
      lastAppsSig = asig;
      pcAppsList = d.apps;
      renderPcApps();
    }
  }
  if (Array.isArray(d.running_apps)) {
    const rw = document.getElementById('runningAppsWrap');
    if (rw && rw.style.display !== 'none') {
      renderRunningApps(d.running_apps);
    }
  }
  if (typeof d.clipboard_text === 'string') {
    const ce = document.getElementById('pcClipResult');
    if (ce) ce.textContent = d.clipboard_text || '(Portapapeles vacío)';
  }
  if (localLiveActive && d.live_view_enabled && d.frame_jpeg_b64) {
    document.getElementById('screenImg').src = 'data:image/jpeg;base64,' + d.frame_jpeg_b64;
  }
}

function syncDeviceSelector() {
  const sel = document.getElementById('devSel');
  const newSig = devs.map(d => `${d.device_id}|${d.device_name}|${d.online ? 1 : 0}`).join(';;');
  if (newSig !== lastDevSig && document.activeElement !== sel) {
    lastDevSig = newSig;
    const cur = sel.value;
    sel.innerHTML = '';
    if (!devs.length) {
      const o = document.createElement('option');
      o.value = '';
      o.textContent = 'Sin dispositivos';
      sel.appendChild(o);
    } else {
      devs.forEach(d => {
        const o = document.createElement('option');
        o.value = d.device_id;
        o.textContent = `${d.device_name} [${d.online ? 'ON' : 'OFF'}]`;
        sel.appendChild(o);
      });
      if (cur && devs.some(d => d.device_id === cur)) sel.value = cur;
    }
  }
}

async function poll() {
  const t = tok.value.trim();
  const badge = document.getElementById('stateBadge');
  if (!t) {
    badge.className = 'status-pill auth-err';
    badge.innerHTML = '<span class="dot"></span><span>Configura Token en ⚙</span>';
    return;
  }
  const isOfflineLocal = (location.protocol === 'file:' || location.hostname === '127.0.0.1' && !location.port);
  if (isOfflineLocal) {
    const okLan = await pollLanOffline();
    if (!okLan) {
      badge.className = 'status-pill offline';
      badge.innerHTML = '<span class="dot"></span><span>Sin internet · Buscando LAN...</span>';
    }
    return;
  }
  try {
    const r = await fetch('/api/devices', { headers: { 'Authorization': 'Bearer ' + t } });
    if (r.status === 401) {
      badge.className = 'status-pill auth-err';
      badge.innerHTML = '<span class="dot"></span><span>Token inválido (401)</span>';
      return;
    }
    const j = await r.json();
    if (!j.ok) return;
    devs = j.devices || [];

    if (j.ai_keys) {
      if (!keysLoaded) {
        cachedAiKeys = j.ai_keys;
        keysLoaded = true;
      } else {
        j.ai_keys.forEach((k, idx) => {
          if (cachedAiKeys[idx]) cachedAiKeys[idx].available = k.available;
        });
      }
    }

    syncDeviceSelector();
    draw();
    devs.forEach(d => {
      if (updatingDeviceId && d.device_id === updatingDeviceId) {
        if (!d.online) {
          updatingSeenOffline = true;
          notifyUpdateProgress(97, 'Instalando nueva versión en la PC...', false);
        } else if (updatingSeenOffline) {
          updatingDeviceId = '';
          updatingSeenOffline = false;
          notifyUpdateProgress(100, '¡hola.exe actualizado correctamente!', true);
        }
      }
      const prev = prevOnlineMap[d.device_id];
      if (prev !== undefined && prev !== !!d.online && appCfg.notifOnline) {
        triggerAlert(d.device_name, d.online ? 'Equipo EN LÍNEA' : 'Equipo DESCONECTADO');
      }
      prevOnlineMap[d.device_id] = !!d.online;
    });
    if (j.logs) {
      const lb = document.getElementById('logsBox');
      lb.textContent = j.logs.length ? j.logs.join('\n') : 'Sin comandos registrados aún.';
      lb.scrollTop = lb.scrollHeight;
      if (j.logs.length) {
        const lastLine = j.logs[j.logs.length - 1];
        if (lastSeenLogLine && lastLine !== lastSeenLogLine) {
          if (appCfg.notifApp && lastLine.includes('App ->')) {
            triggerAlert('Programa en PC', lastLine.replace(/^\[[^\]]+\]\s*/, ''));
          } else if (appCfg.notifAction && lastLine.includes('Comando ->') && !lastLine.includes('mouse_move_rel')) {
            triggerAlert('Acción en PC', lastLine.replace(/^\[[^\]]+\]\s*/, ''));
          }
        }
        lastSeenLogLine = lastLine;
      }
    }
  } catch (e) {
    const okLan = await pollLanOffline();
    if (!okLan) {
      badge.className = 'status-pill offline';
      badge.innerHTML = '<span class="dot"></span><span>Sin conexión · Reintentando...</span>';
    }
  }
}

const stage = document.getElementById('screenStage');
function getPct(cx, cy) {
  const r = document.getElementById('screenImg').getBoundingClientRect();
  if (!r.width || !r.height) return { x: 0.5, y: 0.5 };
  return {
    x: Math.max(0, Math.min(1, (cx - r.left) / r.width)),
    y: Math.max(0, Math.min(1, (cy - r.top) / r.height))
  };
}

function showRipple(clientX, clientY) {
  const rect = stage.getBoundingClientRect();
  const rip = document.createElement('div');
  rip.className = 'click-ripple';
  rip.style.left = (clientX - rect.left) + 'px';
  rip.style.top = (clientY - rect.top) + 'px';
  stage.appendChild(rip);
  setTimeout(() => rip.remove(), 460);
}

attachRelativeSurface(stage, true);
stage.addEventListener('contextmenu', e => e.preventDefault());

connectEmitterWs();
setInterval(poll, 1200);
poll();
</script>
</body>
</html>
"""


@app.route("/")
def index():
    return Response(UI_HTML, mimetype="text/html; charset=utf-8")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
