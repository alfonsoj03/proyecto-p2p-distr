"""
API REST mínima para indexar() y listar_archivos() en memoria por nodo.
"""
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import logging
import sys
import os

# Habilitar imports relativos si fuese necesario
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from services.file.service import indexar, listar_archivos

# Configurar logging
logger = logging.getLogger(__name__)

# Crear aplicación FastAPI
app = FastAPI(
    title="P2P File Service API",
    description="API REST para gestión e indexación de archivos en peer P2P",
    version="1.0.0"
)

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("startup")
async def startup_event():
    """Evento de inicio de la aplicación"""
    logger.info("File API starting up...")

@app.on_event("shutdown")
async def shutdown_event():
    """Evento de cierre de la aplicación"""
    logger.info("File API shutting down...")

# --- API simple: indexar y listar_archivos (sin modelos) ---
@app.post("/indexar")
async def api_indexar(payload: dict):
    """
    Indexa rutas de archivos en memoria para este nodo.
    Body JSON: { "paths": ["/ruta/a/archivo1", "/ruta/a/archivo2", ...] }
    """
    paths = payload.get("paths", []) if isinstance(payload, dict) else []
    added = indexar(paths)
    return {"success": True, "agregados": added, "total": len(listar_archivos())}

@app.get("/archivos")
async def api_listar_archivos():
    """Devuelve el índice simple en memoria."""
    return {"success": True, "data": listar_archivos()}