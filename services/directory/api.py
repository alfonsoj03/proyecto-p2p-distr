"""
API REST para el Microservicio de Directorio P2P.
Endpoints para gestión de peers y descubrimiento de red.
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks, Query, Path
from fastapi.middleware.cors import CORSMiddleware
from typing import List, Optional
import asyncio
import logging

# Importar modelos y servicio
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    PeerInfo, PeerStatus, APIResponse, NetworkStats,
    HealthCheck, PeerConfig
)
from services.directory.service import get_directory_service, DirectoryService

# Configurar logging
logger = logging.getLogger(__name__)

# Crear aplicación FastAPI
app = FastAPI(
    title="P2P Directory Service API",
    description="API REST para gestión de peers y descubrimiento en red P2P",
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
    logger.info("Directory API starting up...")

@app.on_event("shutdown")
async def shutdown_event():
    """Evento de cierre de la aplicación"""
    logger.info("Directory API shutting down...")

# --- Endpoints de gestión de peers ---

@app.post("/peers/register", response_model=APIResponse)
async def register_peer(peer_info: PeerInfo, background_tasks: BackgroundTasks):
    """
    Registra un nuevo peer en la red.
    
    Args:
        peer_info: Información del peer a registrar
        
    Returns:
        Respuesta de la operación
    """
    try:
        directory_service = get_directory_service()
        success = await directory_service.register_peer(peer_info)
        
        if success:
            return APIResponse(
                success=True,
                message=f"Peer {peer_info.peer_id} registered successfully",
                data=peer_info.dict()
            )
        else:
            raise HTTPException(
                status_code=400,
                detail="Failed to register peer"
            )
            
    except Exception as e:
        logger.error(f"Error registering peer: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.delete("/peers/{peer_id}", response_model=APIResponse)
async def unregister_peer(peer_id: str = Path(..., description="ID del peer a desregistrar")):
    """
    Desregistra un peer de la red.
    
    Args:
        peer_id: ID del peer a desregistrar
        
    Returns:
        Respuesta de la operación
    """
    try:
        directory_service = get_directory_service()
        success = await directory_service.unregister_peer(peer_id)
        
        if success:
            return APIResponse(
                success=True,
                message=f"Peer {peer_id} unregistered successfully"
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"Peer {peer_id} not found"
            )
            
    except Exception as e:
        logger.error(f"Error unregistering peer: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/peers", response_model=APIResponse)
async def get_peers(
    status: Optional[str] = Query(None, description="Filtro por estado (online, offline)")
):
    """
    Obtiene lista de peers registrados.
    
    Args:
        status: Filtro opcional por estado
        
    Returns:
        Lista de peers
    """
    try:
        directory_service = get_directory_service()
        
        # Convertir filtro de estado
        status_filter = None
        if status:
            try:
                status_filter = PeerStatus(status.lower())
            except ValueError:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid status filter: {status}"
                )
        
        peers = await directory_service.get_peers(status_filter)
        
        return APIResponse(
            success=True,
            message=f"Found {len(peers)} peers",
            data=[peer.dict() for peer in peers]
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting peers: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/peers/{peer_id}", response_model=APIResponse)
async def get_peer_info(peer_id: str = Path(..., description="ID del peer")):
    """
    Obtiene información de un peer específico.
    
    Args:
        peer_id: ID del peer
        
    Returns:
        Información del peer
    """
    try:
        directory_service = get_directory_service()
        peer_info = await directory_service.get_peer_info(peer_id)
        
        if peer_info:
            return APIResponse(
                success=True,
                message=f"Peer {peer_id} found",
                data=peer_info.dict()
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"Peer {peer_id} not found"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting peer info: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.post("/peers/{peer_id}/ping", response_model=APIResponse)
async def ping_peer(peer_id: str = Path(..., description="ID del peer a hacer ping")):
    """
    Actualiza el timestamp de última actividad de un peer.
    
    Args:
        peer_id: ID del peer
        
    Returns:
        Respuesta de la operación
    """
    try:
        directory_service = get_directory_service()
        success = await directory_service.ping_peer(peer_id)
        
        if success:
            return APIResponse(
                success=True,
                message=f"Peer {peer_id} pinged successfully"
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"Peer {peer_id} not found"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error pinging peer: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

# --- Endpoints de descubrimiento ---

@app.get("/discovery/peers", response_model=APIResponse)
async def discover_peers(
    requesting_peer_id: str = Query(..., description="ID del peer solicitante")
):
    """
    Descubre peers disponibles para un peer solicitante.
    
    Args:
        requesting_peer_id: ID del peer que solicita el descubrimiento
        
    Returns:
        Lista de peers disponibles
    """
    try:
        directory_service = get_directory_service()
        peers = await directory_service.discover_peers(requesting_peer_id)
        
        return APIResponse(
            success=True,
            message=f"Found {len(peers)} available peers",
            data=[peer.dict() for peer in peers]
        )
        
    except Exception as e:
        logger.error(f"Error discovering peers: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

# --- Endpoints de estadísticas ---

@app.get("/stats/network", response_model=APIResponse)
async def get_network_stats():
    """
    Obtiene estadísticas actuales de la red.
    
    Returns:
        Estadísticas de la red P2P
    """
    try:
        directory_service = get_directory_service()
        stats = await directory_service.get_network_stats()
        
        return APIResponse(
            success=True,
            message="Network statistics retrieved",
            data=stats.dict()
        )
        
    except Exception as e:
        logger.error(f"Error getting network stats: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

# --- Endpoints de salud ---

@app.get("/health", response_model=APIResponse)
async def health_check():
    """
    Verifica el estado de salud del servicio.
    
    Returns:
        Estado de salud del Directory Service
    """
    try:
        directory_service = get_directory_service()
        health = directory_service.get_health_status()
        
        return APIResponse(
            success=True,
            message="Directory Service is healthy",
            data=health.dict()
        )
        
    except Exception as e:
        logger.error(f"Error in health check: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Service unhealthy: {str(e)}"
        )

@app.get("/", response_model=APIResponse)
async def root():
    """
    Endpoint raíz con información del servicio.
    
    Returns:
        Información básica del Directory Service
    """
    return APIResponse(
        success=True,
        message="P2P Directory Service API",
        data={
            "service": "Directory Service",
            "version": "1.0.0",
            "description": "Microservicio para gestión de peers y descubrimiento en red P2P",
            "endpoints": {
                "register": "POST /peers/register",
                "unregister": "DELETE /peers/{peer_id}",
                "list_peers": "GET /peers",
                "get_peer": "GET /peers/{peer_id}",
                "ping": "POST /peers/{peer_id}/ping",
                "discover": "GET /discovery/peers",
                "network_stats": "GET /stats/network",
                "health": "GET /health"
            }
        }
    )

# --- Handlers de errores ---

@app.exception_handler(404)
async def not_found_handler(request, exc):
    """Handler para errores 404"""
    return APIResponse(
        success=False,
        message="Resource not found",
        error="The requested resource was not found"
    )

@app.exception_handler(500)
async def internal_error_handler(request, exc):
    """Handler para errores 500"""
    return APIResponse(
        success=False,
        message="Internal server error",
        error="An internal error occurred"
    )
