"""
API REST para el Microservicio de Transferencias P2P.
Endpoints para servicios ECO/DUMMY de upload y download.
"""

from fastapi import FastAPI, HTTPException, Query, Path, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from typing import List, Optional, Dict, Any
import logging
import os
import asyncio
from io import BytesIO

# Importar modelos y servicio
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    FileInfo, TransferRequest, TransferStatus, APIResponse, HealthCheck
)
from services.transfer.service import get_transfer_service
from services.file.service import get_file_service

# Configurar logging
logger = logging.getLogger(__name__)

# Crear aplicación FastAPI
app = FastAPI(
    title="P2P Transfer Service API",
    description="API REST para servicios ECO/DUMMY de transferencias P2P",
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
    logger.info("Transfer API starting up...")

@app.on_event("shutdown")
async def shutdown_event():
    """Evento de cierre de la aplicación"""
    logger.info("Transfer API shutting down...")

# --- Endpoints de descarga (ECO/DUMMY) ---

@app.get("/transfer/download/{file_id}")
async def download_file(
    file_id: str = Path(..., description="ID del archivo a descargar"),
    chunk_size: int = Query(8192, ge=1024, le=65536, description="Tamaño del chunk")
):
    """
    Descarga ECO/DUMMY de un archivo.
    
    Args:
        file_id: ID del archivo
        chunk_size: Tamaño del chunk para streaming
        
    Returns:
        Stream del archivo
    """
    try:
        # Verificar que el archivo existe
        file_service = get_file_service()
        file_info = await file_service.get_file_info(file_id)
        
        if not file_info:
            raise HTTPException(
                status_code=404,
                detail=f"File {file_id} not found"
            )
        
        if not os.path.exists(file_info.file_path):
            raise HTTPException(
                status_code=404,
                detail=f"File path not found: {file_info.file_path}"
            )
        
        # Obtener servicio de transferencias
        transfer_service = get_transfer_service()
        
        # Crear stream de descarga
        file_stream = transfer_service.stream_file_download(file_info.file_path, chunk_size)
        
        # Actualizar contador de descargas
        file_info.download_count += 1
        
        logger.info(f"Starting download: {file_info.filename}")
        
        return StreamingResponse(
            file_stream,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f"attachment; filename={file_info.filename}",
                "Content-Length": str(file_info.file_size)
            }
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error downloading file {file_id}: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.post("/transfer/initiate_download", response_model=APIResponse)
async def initiate_download(
    file_id: str = Form(..., description="ID del archivo"),
    target_path: Optional[str] = Form(None, description="Ruta de destino opcional")
):
    """
    Inicia descarga ECO/DUMMY de un archivo.
    
    Args:
        file_id: ID del archivo
        target_path: Ruta de destino opcional
        
    Returns:
        ID de la transferencia
    """
    try:
        # Verificar que el archivo existe
        file_service = get_file_service()
        file_info = await file_service.get_file_info(file_id)
        
        if not file_info:
            raise HTTPException(
                status_code=404,
                detail=f"File {file_id} not found"
            )
        
        # Iniciar descarga
        transfer_service = get_transfer_service()
        transfer_id = await transfer_service.initiate_download(file_info, target_path)
        
        return APIResponse(
            success=True,
            message=f"Download initiated for {file_info.filename}",
            data={
                "transfer_id": transfer_id,
                "file_id": file_id,
                "filename": file_info.filename
            }
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error initiating download: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

# --- Endpoints de upload (ECO/DUMMY) ---

@app.post("/transfer/upload", response_model=APIResponse)
async def upload_file(
    file: UploadFile = File(..., description="Archivo a subir"),
    target_peer_id: str = Form(..., description="ID del peer destino")
):
    """
    Upload ECO/DUMMY de un archivo.
    
    Args:
        file: Archivo a subir
        target_peer_id: ID del peer destino
        
    Returns:
        ID de la transferencia
    """
    try:
        transfer_service = get_transfer_service()
        
        # Leer contenido del archivo
        file_content = await file.read()
        
        # Crear archivo temporal
        temp_path = os.path.join(
            transfer_service.temp_dir,
            f"upload_{file.filename}"
        )
        
        with open(temp_path, 'wb') as f:
            f.write(file_content)
        
        # Iniciar upload
        transfer_id = await transfer_service.initiate_upload(temp_path, target_peer_id)
        
        return APIResponse(
            success=True,
            message=f"Upload initiated for {file.filename}",
            data={
                "transfer_id": transfer_id,
                "filename": file.filename,
                "size": len(file_content),
                "target_peer": target_peer_id
            }
        )
        
    except Exception as e:
        logger.error(f"Error uploading file: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.post("/transfer/receive", response_model=APIResponse)
async def receive_file_upload(
    file: UploadFile = File(..., description="Archivo recibido")
):
    """
    Recibe upload de archivo desde otro peer.
    
    Args:
        file: Archivo recibido
        
    Returns:
        Información del archivo recibido
    """
    try:
        transfer_service = get_transfer_service()
        
        # Crear stream asíncrono del archivo
        async def file_stream():
            content = await file.read()
            chunk_size = 8192
            for i in range(0, len(content), chunk_size):
                yield content[i:i + chunk_size]
        
        # Recibir archivo
        file_path = await transfer_service.receive_file_upload(
            file.filename, file_stream()
        )
        
        return APIResponse(
            success=True,
            message=f"File {file.filename} received successfully",
            data={
                "filename": file.filename,
                "size": file.size or 0,
                "saved_path": file_path
            }
        )
        
    except Exception as e:
        logger.error(f"Error receiving file: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

# --- Endpoints de gestión de transferencias ---

@app.get("/transfer/status/{transfer_id}", response_model=APIResponse)
async def get_transfer_status(
    transfer_id: str = Path(..., description="ID de la transferencia")
):
    """
    Obtiene estado de una transferencia.
    
    Args:
        transfer_id: ID de la transferencia
        
    Returns:
        Estado de la transferencia
    """
    try:
        transfer_service = get_transfer_service()
        transfer_status = await transfer_service.get_transfer_status(transfer_id)
        
        if transfer_status:
            return APIResponse(
                success=True,
                message=f"Transfer {transfer_id} status retrieved",
                data=transfer_status.dict()
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"Transfer {transfer_id} not found"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting transfer status: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.post("/transfer/cancel/{transfer_id}", response_model=APIResponse)
async def cancel_transfer(
    transfer_id: str = Path(..., description="ID de la transferencia")
):
    """
    Cancela una transferencia.
    
    Args:
        transfer_id: ID de la transferencia
        
    Returns:
        Resultado de la cancelación
    """
    try:
        transfer_service = get_transfer_service()
        success = await transfer_service.cancel_transfer(transfer_id)
        
        if success:
            return APIResponse(
                success=True,
                message=f"Transfer {transfer_id} cancelled successfully"
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"Transfer {transfer_id} not found"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error cancelling transfer: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/transfer/active", response_model=APIResponse)
async def list_active_transfers():
    """
    Lista transferencias activas.
    
    Returns:
        Lista de transferencias activas
    """
    try:
        transfer_service = get_transfer_service()
        active_transfers = await transfer_service.list_active_transfers()
        
        return APIResponse(
            success=True,
            message=f"Found {len(active_transfers)} active transfers",
            data=list(active_transfers.values())
        )
        
    except Exception as e:
        logger.error(f"Error listing active transfers: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/transfer/stats", response_model=APIResponse)
async def get_transfer_stats():
    """
    Obtiene estadísticas del servicio de transferencias.
    
    Returns:
        Estadísticas del servicio
    """
    try:
        transfer_service = get_transfer_service()
        stats = transfer_service.get_stats()
        
        return APIResponse(
            success=True,
            message="Transfer statistics retrieved",
            data=stats
        )
        
    except Exception as e:
        logger.error(f"Error getting transfer stats: {e}")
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
        Estado de salud del Transfer Service
    """
    try:
        transfer_service = get_transfer_service()
        health = transfer_service.get_health_status()
        
        return APIResponse(
            success=True,
            message="Transfer Service is healthy",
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
        Información básica del Transfer Service
    """
    return APIResponse(
        success=True,
        message="P2P Transfer Service API",
        data={
            "service": "Transfer Service",
            "version": "1.0.0",
            "description": "Microservicio para transferencias ECO/DUMMY en peer P2P",
            "endpoints": {
                "download_file": "GET /transfer/download/{file_id}",
                "initiate_download": "POST /transfer/initiate_download",
                "upload_file": "POST /transfer/upload",
                "receive_file": "POST /transfer/receive",
                "transfer_status": "GET /transfer/status/{transfer_id}",
                "cancel_transfer": "POST /transfer/cancel/{transfer_id}",
                "active_transfers": "GET /transfer/active",
                "transfer_stats": "GET /transfer/stats",
                "health": "GET /health"
            }
        }
    )
