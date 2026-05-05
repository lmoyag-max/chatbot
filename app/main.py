# /opt/huap-chat/app/main.py
# Soporte HUAP – Chat IA (FastAPI + Ollama + SSE)
#
# Endpoints:
#   GET  /               -> entrega el frontend (static/index.html)
#   GET  /api/health     -> healthcheck
#   POST /api/chat       -> chat normal (JSON)
#   GET  /api/chat/stream?message=...&sid=...  -> streaming SSE (EventSource)
#
# Requisitos:
#   pip install fastapi uvicorn httpx
#
# Notas:
# - Ollama corre en 127.0.0.1:11434
# - Uvicorn corre en 127.0.0.1:8000 (detrás de Nginx)
# - Streaming SSE: NO debe haber buffering en Nginx para /api/chat/stream

from __future__ import annotations

import json
import os
import re
import time
import asyncio
from dataclasses import dataclass, field
from collections import deque
from typing import AsyncGenerator, Dict, Any, Optional, Deque

import httpx
from fastapi import FastAPI, Query, Body, HTTPException
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

# =========================
# Configuración
# =========================
PROJECT_ROOT = "/opt/huap-chat"

STATIC_DIR = os.getenv("STATIC_DIR", f"{PROJECT_ROOT}/static")
INDEX_HTML = os.getenv("INDEX_HTML", f"{STATIC_DIR}/index.html")

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://127.0.0.1:11434")
MODEL = os.getenv("MODEL", "phi3:mini")

# Prompt corto (mejor rendimiento)
SYSTEM_PROMPT = os.getenv(
    "SYSTEM_PROMPT",
    "Eres Soporte HUAP (TI).\n"
    "Responde en español, claro y profesional.\n"
    "Sé breve y directo.\n"
    "Entrega solo información básica y accionable.\n"
    "Si es técnico, usa pasos numerados cortos.\n"
    "Si falta información, solicita solo lo mínimo necesario.\n"
    "No inventes procedimientos.\n"
    "No solicites ni menciones datos sensibles o clínicos.\n"
    "No ofrezcas contacto humano salvo insistencia del usuario.\n"
    "No escribas 'Usuario:' ni simules diálogos.\n"
    "No incluyas ejemplos salvo que se soliciten.\n"
)

DEFAULT_OPTIONS = {
    "num_ctx": int(os.getenv("OLLAMA_NUM_CTX", "1024")),
    "num_predict": int(os.getenv("OLLAMA_NUM_PREDICT", "140")),
}
KEEP_ALIVE = os.getenv("OLLAMA_KEEP_ALIVE", "30m")

REQ_PORTAL_URL = os.getenv("REQ_PORTAL_URL", "http://solicitudes.hhuap.local/")
ESCALATION_PHONE = os.getenv("ESCALATION_PHONE", "Anexo 281499")
ESCALATION_EMAIL = os.getenv("ESCALATION_EMAIL", "operaciones@huap.online")

# =========================
# Respuesta rápida Redcap (sin LLM)
# =========================
REDCAP_PHONE = os.getenv("REDCAP_PHONE", "Anexo 281313")
REDCAP_EMAIL = os.getenv("REDCAP_EMAIL", "francisca.perez@redsalud.gob.cl")

REDCAP_QUICK_REPLY = (
    "Redcap:\n"
    f"Si tiene problemas con Redcap, se puede comunicar al {REDCAP_PHONE} "
    f"o puede enviar un correo electrónico a {REDCAP_EMAIL}."
)

def is_redcap_message(text: str) -> bool:
    t = (text or "").lower()
    return ("redcap" in t) or ("rescapo" in t)

# =========================
# Memoria corta por sesión
# =========================
@dataclass
class SessionState:
    history: Deque[dict] = field(default_factory=lambda: deque(maxlen=12))
    last_topic: str = ""
    last_seen: float = field(default_factory=lambda: time.time())

SESSIONS: dict[str, SessionState] = {}
SESSIONS_LOCK = asyncio.Lock()
SESSION_TTL_SECONDS = int(os.getenv("SESSION_TTL_SECONDS", "7200"))

# =========================
# App
# =========================
app = FastAPI(title="Soporte HUAP - Chat IA", version="1.0.0")

if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# =========================
# Utilidades
# =========================
def sse(data: Dict[str, Any]) -> str:
    return f"data: {json.dumps(data, ensure_ascii=False)}\n\n"

def is_greeting(text: str) -> bool:
    t = (text or "").lower().strip()
    return bool(
        re.match(
            r"^(hol\w*|buenas|buenos\s+dias|buenas\s+tardes|buenas\s+noches|hey|hello)\b",
            t,
        )
    )

def greeting_reply() -> str:
    return "Hola 👋 Soy Soporte HUAP – Chat IA. Indica el sistema (SINA/ERP/LIS/RIS-PACS/Red/Correo/Office) y el síntoma."


# ✅ NUEVO: evitar que "gracias/ok/vale/listo" entren a la LLM
def is_thanks(text: str) -> bool:
    t = (text or "").strip().lower()
    return t in {
        "gracias", "muchas gracias", "gracias!", "gracias.",
        "ok", "oka", "okey", "okey gracias",
        "vale", "listo", "perfecto", "genial", "thanks"
    }

def thanks_reply() -> str:
    return "De nada 🙂. Si necesitas algo, dime el sistema (SINA/ERP/LIS/RIS-PACS/Red/Correo/Office/Redcap) y el síntoma."

def user_insists(text: str) -> bool:
    t = (text or "").lower()
    return any(w in t for w in [
        "insisto", "urgente", "humano", "escalar", "escalamiento",
        "no sirve", "no funciona", "sigue igual", "critico", "crítico",
        "necesito hablar", "persona"
    ])

def is_escalation_only(text: str) -> bool:
    t = (text or "").strip().lower()
    return t in {"escalar", "escalamiento", "humano", "contacto", "hablar", "hablar con humano", "persona"}

def escalation_hint() -> str:
    return (
        f"Si necesitas escalar y hablar con un humano: {ESCALATION_PHONE} "
        f"o envía tu requerimiento a {ESCALATION_EMAIL}."
    )

def escalation_reply(topic: str) -> str:
    if topic:
        return f"Escalamiento ({topic}):\n{escalation_hint()}"
    return escalation_hint()

def is_access_request(text: str) -> bool:
    t = (text or "").lower()
    return any(k in t for k in [
        "clave", "claves", "contraseña", "password", "usuario", "cuenta",
        "acceso", "permisos", "permiso", "perfil", "rol",
        "bloqueo", "bloqueado", "reset", "restablecer", "habilitar",
        "crear usuario", "alta usuario"
    ])

def detect_system_hint(text: str) -> str:
    t = (text or "").lower()
    if "sina" in t or "ficha" in t:
        return "SINA / Ficha Clínica"
    if "erp" in t or "bodega" in t or "pedido" in t:
        return "ERP (Pedidos Bodega)"
    if "lis" in t or "laboratorio" in t:
        return "LIS (Laboratorio)"
    if "ris" in t or "pacs" in t or "rayos" in t or "imagenologia" in t or "imagenología" in t:
        return "RIS/PACS (Imagenología/Rayos)"
    if "correo" in t or "outlook" in t or "email" in t:
        return "Correo"
    if "internet" in t or "wifi" in t or "red" in t or "navega" in t:
        return "Red/Internet"
    if "word" in t or "excel" in t or "powerpoint" in t or "office" in t:
        return "Office"
    return "el sistema"

def access_reply(system_name: str) -> str:
    return (
        f"Solicitud de accesos/claves para {system_name}:\n"
        f"1) Ingresa un requerimiento en: {REQ_PORTAL_URL}\n"
        "2) Indica: nombre completo, RUT, unidad/servicio, sistema y perfil/rol requerido.\n"
        "3) Si es bloqueo/error: adjunta captura + hora del evento.\n"
    )

# =========================
# ✅ FIX LOOP: mensajes cortos válidos NO son ambiguos
# =========================
SHORT_OK = {
    "sina", "erp", "lis", "ris", "pacs", "ris-pacs", "ris/pacs",
    "red", "correo", "email", "outlook",
    "office", "word", "excel", "powerpoint",
    "lme", "redcap", "rescapo"
}

# =========================
# PASO 2: Bloqueo mensajes cortos / ambiguos
# =========================
def is_too_short_or_ambiguous(text: str) -> bool:
    t = (text or "").strip().lower()

    if t in SHORT_OK:
        return False

    if len(t) < 6:
        return True

    if re.fullmatch(r"\d+", t):
        return True

    if t in {
        "hola", "ok", "ya", "dale", "como", "1", "1como",
        "ayuda", "help", "ffff", "fffff", "aaaa", "bbbb", "2233"
    }:
        return True

    return False

CLARIFY_MESSAGE = (
    "Para ayudarte bien, dime:\n"
    "1) ¿Qué sistema? (SINA / ERP / LIS / RIS-PACS / Red / Correo /REDCAP U Otros)\n"
    "2) ¿Qué error o síntoma ves?\n"
    "3) ¿Desde cuándo ocurre y a cuántas personas afecta?"
)

def cleanup_sessions(now: float) -> None:
    to_delete = [sid for sid, s in SESSIONS.items() if (now - s.last_seen) > SESSION_TTL_SECONDS]
    for sid in to_delete:
        del SESSIONS[sid]

async def get_session(sid: str) -> SessionState:
    now = time.time()
    async with SESSIONS_LOCK:
        cleanup_sessions(now)
        sess = SESSIONS.get(sid)
        if not sess:
            sess = SessionState()
            SESSIONS[sid] = sess
        sess.last_seen = now
        return sess

async def add_history(sid: str, role: str, content: str) -> None:
    if not content:
        return
    async with SESSIONS_LOCK:
        sess = SESSIONS.get(sid)
        if not sess:
            sess = SessionState()
            SESSIONS[sid] = sess
        sess.history.append({"role": role, "content": content})

def build_prompt_with_memory(history: list[dict], user_msg: str) -> str:
    convo = ""
    for m in history:
        role = m.get("role", "")
        content = (m.get("content") or "").strip()
        if not content:
            continue
        if role == "user":
            convo += f"Usuario: {content}\n"
        elif role == "assistant":
            convo += f"Asistente: {content}\n"
    convo += f"Usuario: {user_msg}\nAsistente:"
    return f"{SYSTEM_PROMPT}\n{convo}"

# =========================
# Plantillas rápidas (sin IA)
# =========================
TEMPLATES = [
    {
        "id": "SINA_FICHA",
        "keywords": ["sina", "ficha clinica", "ficha clínica", "florence"],
        "reply": (
            "SINA / Ficha Clínica:\n"
            "1) Confirma si afecta a 1 usuario o a varios.\n"
            "2) Cierra sesión y vuelve a probar.\n"
            "3) Verifica si hay red (intranet/otro sitio interno).\n"
            "4) Si hay error: anota mensaje exacto + hora + unidad.\n"
            "5) Si el error persiste, puede llamar al anexo 281499 o desde celular +56115681499 o enviar un correo a operaciones@huap.online.\n"
            "Si es clave/permisos/bloqueo: usa “Accesos y Usuario / REQ TI”."
        ),
    },
    {
        "id": "ERP",
        "keywords": ["erp", "bodega", "inos", "cenabast", "factura", "compra"],
        "reply": (
            "ERP:\n"
            "1) Confirma si es caída total o solo un módulo.\n"
            "2) Prueba desde otro PC/usuario/red.\n"
            "3) Si es lentitud: reporta hora, módulo y unidad.\n"
            "4) Adjunta captura + mensaje exacto.\n"
            "5) Si el error persiste, puede llamar al anexo 281499 o desde celular +56115681499 o enviar un correo a operaciones@huap.online.\n"
        ),
    },
    {
        "id": "RED",
        "keywords": ["red", "wifi", "internet", "no navega", "lento", "latencia", "ping"],
        "reply": (
            "Red / Conectividad:\n"
            "1) Confirma si afecta a 1 equipo o a toda el área.\n"
            "2) Prueba cable vs Wi-Fi.\n"
            "3) Prueba ping a puerta de enlace y a un sitio interno.\n"
            "4) Indica ubicación (torre/piso/unidad) + hora.\n"
            "5) Si el error persiste, puede llamar al anexo 281499 o desde celular +56115681499 o enviar un correo a operaciones@huap.online.\n"
        ),
    },
    {
        "id": "CORREO",
        "keywords": ["correo", "outlook", "email", "mail", "microsoft 365", "office 365"],
        "reply": (
            "Correo / Outlook:\n"
            "1) Confirma si es webmail o Outlook escritorio.\n"
            "2) Revisa conectividad (VPN/Wi-Fi).\n"
            "3) Si es contraseña/bloqueo, ingresa REQ TI.\n"
            "4) Adjunta captura + hora.\n"
            "5) Si el error persiste, puede llamar al anexo 281499 o desde celular +56115681499 o enviar un correo a operaciones@huap.online.\n"
        ),
    },
    {
        "id": "LME",
        "keywords": ["lme", "licencia medica", "licencia médica", "token", "libre movimiento extensivo"],
        "reply": (
            "Licencia Médica Electrónica (LME):\n"
            "1) Confirma si afecta a 1 usuario o a varios.\n"
            "2) Prueba cerrar sesión y volver a ingresar.\n"
            "3) Verifica red/intranet.\n"
            "4) Registra mensaje exacto + hora + unidad.\n"
            "5) Si el error persiste, puede llamar al anexo 281499 o desde celular +56115681499 o enviar un correo a operaciones@huap.online.\n"
            "Si es clave/permisos/bloqueo: ingresa “Accesos y Usuario / REQ TI”."
        ),
    },
]

def find_template(user_text: str) -> Optional[dict]:
    t = (user_text or "").lower()
    for tpl in TEMPLATES:
        for kw in tpl.get("keywords", []):
            if kw and kw in t:
                return tpl
    return None

# =========================
# Ollama helpers
# =========================
async def ollama_generate_nonstream(prompt: str) -> str:
    url = f"{OLLAMA_URL}/api/generate"
    payload = {
        "model": MODEL,
        "prompt": prompt,
        "stream": False,
        "options": DEFAULT_OPTIONS,
        "keep_alive": KEEP_ALIVE,
    }
    async with httpx.AsyncClient(timeout=120) as client:
        r = await client.post(url, json=payload)
        r.raise_for_status()
        data = r.json()
        return (data.get("response") or "").strip()

async def ollama_stream(prompt: str) -> AsyncGenerator[str, None]:
    url = f"{OLLAMA_URL}/api/generate"
    payload = {
        "model": MODEL,
        "prompt": prompt,
        "stream": True,
        "options": DEFAULT_OPTIONS,
        "keep_alive": KEEP_ALIVE,
    }
    async with httpx.AsyncClient(timeout=None) as client:
        async with client.stream("POST", url, json=payload) as r:
            r.raise_for_status()
            async for line in r.aiter_lines():
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if obj.get("done"):
                    break
                token = obj.get("response")
                if token:
                    yield token

# =========================
# Rutas
# =========================
@app.get("/")
async def index() -> FileResponse:
    if not os.path.isfile(INDEX_HTML):
        raise HTTPException(status_code=404, detail=f"No existe index.html en {INDEX_HTML}")
    return FileResponse(INDEX_HTML)

@app.get("/api/health")
async def health() -> JSONResponse:
    return JSONResponse(
        {
            "status": "ok",
            "model": MODEL,
            "ollama_url": OLLAMA_URL,
            "ts": int(time.time()),
        }
    )

@app.post("/api/chat")
async def chat(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    message = (payload.get("message") or "").strip()
    sid = (payload.get("sid") or "anon").strip()

    if not message:
        raise HTTPException(status_code=400, detail="Falta 'message'")

    # 0) Saludos: instantáneo (SIN IA)
    if is_greeting(message):
        reply = greeting_reply()
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    # 0.1) Gracias/OK: instantáneo (SIN IA)
    if is_thanks(message):
        reply = thanks_reply()
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    # 0.2) Redcap/Rescapo: instantáneo (SIN IA)
    if is_redcap_message(message):
        reply = REDCAP_QUICK_REPLY
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    # ✅ PASO 2: bloquear mensajes ambiguos (SIN IA)
    if is_too_short_or_ambiguous(message):
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", CLARIFY_MESSAGE)
        return JSONResponse({"reply": CLARIFY_MESSAGE})

    sess = await get_session(sid)

    topic = detect_system_hint(message)
    if topic and topic != "el sistema":
        async with SESSIONS_LOCK:
            sess.last_topic = topic

    if is_escalation_only(message):
        async with SESSIONS_LOCK:
            tpc = sess.last_topic
        reply = escalation_reply(tpc)
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    if is_access_request(message):
        sysname = detect_system_hint(message)
        reply = access_reply(sysname)
        if user_insists(message):
            reply += "\n\n" + escalation_hint()
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    tpl = find_template(message)
    if tpl:
        reply = tpl["reply"]
        if user_insists(message):
            reply = reply.rstrip() + "\n\n" + escalation_hint()
        await add_history(sid, "user", message)
        await add_history(sid, "assistant", reply)
        return JSONResponse({"reply": reply})

    async with SESSIONS_LOCK:
        history_list = list(sess.history)

    prompt = build_prompt_with_memory(history_list, message)

    await add_history(sid, "user", message)
    reply = await ollama_generate_nonstream(prompt)
    await add_history(sid, "assistant", reply)

    if user_insists(message):
        reply = reply.rstrip() + "\n\n" + escalation_hint()

    return JSONResponse({"reply": reply})


@app.get("/api/chat/stream")
async def chat_stream(
    message: str = Query(..., min_length=1),
    sid: str = Query("anon", min_length=1),
) -> StreamingResponse:
    msg = (message or "").strip()

    # B0) Saludos: instantáneo (SIN IA)
    if is_greeting(msg):
        async def quick_greet() -> AsyncGenerator[str, None]:
            out = greeting_reply()
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_greet(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    # B0.1) Gracias/OK: instantáneo (SIN IA)
    if is_thanks(msg):
        async def quick_thanks() -> AsyncGenerator[str, None]:
            out = thanks_reply()
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_thanks(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    # B0.2) Redcap/Rescapo: instantáneo (SIN IA)
    if is_redcap_message(msg):
        async def quick_redcap() -> AsyncGenerator[str, None]:
            out = REDCAP_QUICK_REPLY
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_redcap(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    # ✅ PASO 2: bloquear mensajes ambiguos y responder con SSE válido
    if is_too_short_or_ambiguous(msg):
        async def quick_clarify() -> AsyncGenerator[str, None]:
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", CLARIFY_MESSAGE)
            yield sse({"type": "token", "value": CLARIFY_MESSAGE})
            yield sse({"type": "done"})

        return StreamingResponse(
            quick_clarify(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    sess = await get_session(sid)

    topic = detect_system_hint(msg)
    if topic and topic != "el sistema":
        async with SESSIONS_LOCK:
            sess.last_topic = topic

    if is_escalation_only(msg):
        async def quick_escalation() -> AsyncGenerator[str, None]:
            async with SESSIONS_LOCK:
                tpc = sess.last_topic
            out = escalation_reply(tpc)
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_escalation(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    if is_access_request(msg):
        async def quick_access() -> AsyncGenerator[str, None]:
            sysname = detect_system_hint(msg)
            out = access_reply(sysname)
            if user_insists(msg):
                out += "\n\n" + escalation_hint()
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_access(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    tpl = find_template(msg)
    if tpl:
        async def quick_tpl() -> AsyncGenerator[str, None]:
            out = tpl["reply"]
            if user_insists(msg):
                out = out.rstrip() + "\n\n" + escalation_hint()
            await add_history(sid, "user", msg)
            await add_history(sid, "assistant", out)
            yield sse({"type": "token", "value": out})
            yield sse({"type": "done"})
        return StreamingResponse(
            quick_tpl(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    async def event_generator() -> AsyncGenerator[str, None]:
        yield sse({"type": "status", "value": "generando"})

        async with SESSIONS_LOCK:
            history_list = list(sess.history)

        prompt = build_prompt_with_memory(history_list, msg)

        await add_history(sid, "user", msg)

        answer_accum = []
        try:
            async for token in ollama_stream(prompt):
                answer_accum.append(token)
                yield sse({"type": "token", "value": token})

            answer_text = "".join(answer_accum).strip()
            await add_history(sid, "assistant", answer_text)

            if user_insists(msg):
                yield sse({"type": "token", "value": "\n\n" + escalation_hint()})

            yield sse({"type": "done"})
        except httpx.HTTPError as e:
            yield sse({"type": "error", "value": f"Error Ollama: {str(e)}"})
            yield sse({"type": "done"})
        except Exception as e:
            yield sse({"type": "error", "value": f"Error interno: {str(e)}"})
            yield sse({"type": "done"})

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )
