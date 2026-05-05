# /opt/huap-chat/app/main.py
# Soporte HUAP – Chat IA (FastAPI + Ollama + SSE)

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
# Configuración general
# =========================
PROJECT_ROOT = "/opt/huap-chat"
STATIC_DIR = f"{PROJECT_ROOT}/static"
INDEX_HTML = f"{STATIC_DIR}/index.html"

OLLAMA_URL = "http://127.0.0.1:11434"
MODEL = "phi3:mini"

SYSTEM_PROMPT = (
    "Eres Soporte HUAP (TI).\n"
    "Responde en español, claro y profesional.\n"
    "Sé breve y directo.\n"
    "Usa pasos numerados cuando corresponda.\n"
    "No inventes procedimientos.\n"
    "No pidas datos sensibles.\n"
)

DEFAULT_OPTIONS = {"num_ctx": 1024, "num_predict": 140}
KEEP_ALIVE = "30m"

REQ_PORTAL_URL = "http://solicitudes.hhuap.local/"
ESCALATION_PHONE = "Anexo 281499"
ESCALATION_EMAIL = "operaciones@huap.online"

# 🔹 Redcap (respuesta fija, sin IA)
REDCAP_PHONE = "Anexo 281313"
REDCAP_QUICK_REPLY = (
    "Redcap:\n"
    f"Si tiene problemas con Redcap, se puede comunicar al {REDCAP_PHONE}o puede enviar un correo electronico a francisca.perez@redsalud.gob.cl."
)

def is_redcap_message(text: str) -> bool:
    t = (text or "").lower()
    return "redcap" in t or "rescapo" in t

# =========================
# Memoria corta por sesión
# =========================
@dataclass
class SessionState:
    history: Deque[dict] = field(default_factory=lambda: deque(maxlen=12))
    last_topic: str = ""
    last_seen: float = field(default_factory=time.time)

SESSIONS: dict[str, SessionState] = {}
SESSIONS_LOCK = asyncio.Lock()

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
    return bool(re.match(r"^(hol\w*|buenas|hello|hey)\b", (text or "").lower()))

def greeting_reply() -> str:
    return "Hola 👋 Soy Soporte HUAP – Chat IA. Indica el sistema y el problema."

def is_access_request(text: str) -> bool:
    t = (text or "").lower()
    return any(k in t for k in [
        "clave","claves","contraseña","password","usuario","acceso",
        "permisos","bloqueo","reset","habilitar"
    ])

def access_reply(system_name: str) -> str:
    return (
        f"Solicitud de accesos para {system_name}:\n"
        f"Ingrese requerimiento en {REQ_PORTAL_URL}"
    )

def detect_system_hint(text: str) -> str:
    t = (text or "").lower()
    if "sina" in t: return "SINA"
    if "erp" in t: return "ERP"
    if "lis" in t: return "LIS"
    if "ris" in t or "pacs" in t: return "RIS/PACS"
    if "correo" in t: return "Correo"
    if "red" in t or "wifi" in t: return "Red"
    return "el sistema"

# =========================
# Rutas
# =========================
@app.get("/")
async def root():
    return FileResponse(INDEX_HTML)

@app.get("/api/health")
async def health():
    return {"status": "ok", "model": MODEL}

@app.post("/api/chat")
async def chat(payload: Dict[str, Any] = Body(...)):
    message = (payload.get("message") or "").strip()
    sid = payload.get("sid", "anon")

    if not message:
        raise HTTPException(status_code=400, detail="Mensaje vacío")

    # 🔹 Redcap primero (sin IA)
    if is_redcap_message(message):
        return {"reply": REDCAP_QUICK_REPLY}

    if is_greeting(message):
        return {"reply": greeting_reply()}

    if is_access_request(message):
        return {"reply": access_reply(detect_system_hint(message))}

    # IA (fallback)
    prompt = f"{SYSTEM_PROMPT}\nUsuario: {message}\nAsistente:"
    async with httpx.AsyncClient() as client:
        r = await client.post(
            f"{OLLAMA_URL}/api/generate",
            json={"model": MODEL, "prompt": prompt, "stream": False},
            timeout=120
        )
        r.raise_for_status()
        return {"reply": r.json().get("response","")}

@app.get("/api/chat/stream")
async def chat_stream(message: str = Query(...), sid: str = Query("anon")):

    if is_redcap_message(message):
        async def quick():
            yield sse({"type":"token","value":REDCAP_QUICK_REPLY})
            yield sse({"type":"done"})
        return StreamingResponse(
            quick(),
            media_type="text/event-stream",
            headers={"X-Accel-Buffering":"no"}
        )

    async def stream():
        yield sse({"type":"status","value":"generando"})
        prompt = f"{SYSTEM_PROMPT}\nUsuario: {message}\nAsistente:"
        async with httpx.AsyncClient(timeout=None) as client:
            async with client.stream(
                "POST",
                f"{OLLAMA_URL}/api/generate",
                json={"model":MODEL,"prompt":prompt,"stream":True}
            ) as r:
                async for line in r.aiter_lines():
                    if not line: continue
                    data = json.loads(line)
                    if "response" in data:
                        yield sse({"type":"token","value":data["response"]})
                    if data.get("done"):
                        break
        yield sse({"type":"done"})

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"X-Accel-Buffering":"no"}
    )
