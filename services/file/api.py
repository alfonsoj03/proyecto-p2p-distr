"""
API REST para el Microservicio de Archivos P2P.
Endpoints para gestión, búsqueda e indexación de archivos.
"""

from fastapi import FastAPI, HTTPException, Query, Path, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from typing import List, Optional
import logging
import os
import asyncio

# Importar modelos y servicio
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    FileInfo, FileType, SearchQuery, SearchResult,
    APIResponse, HealthCheck
)
from services.file.service import get_file_service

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

# --- Endpoints de archivos ---

@app.get("/files", response_model=APIResponse)
async def get_files(
    file_type: Optional[str] = Query(None, description="Filtro por tipo de archivo"),
    limit: int = Query(100, ge=1, le=1000, description="Número máximo de archivos"),
    offset: int = Query(0, ge=0, description="Offset para paginación")
):
    """
    Obtiene lista de archivos del peer local.
    
    Args:
        file_type: Filtro opcional por tipo
        limit: Límite de resultados
        offset: Offset para paginación
        
    Returns:
        Lista de archivos
    """
    try:
        file_service = get_file_service()
        
        # Convertir filtro de tipo
        type_filter = None
        if file_type:
            try:
                type_filter = FileType(file_type.lower())
            except ValueError:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid file type: {file_type}"
                )
        
        files = await file_service.get_all_files(type_filter, limit, offset)
        
        return APIResponse(
            success=True,
            message=f"Found {len(files)} files",
            data=[file_info.dict() for file_info in files]
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting files: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/files/{file_id}", response_model=APIResponse)
async def get_file_info(file_id: str = Path(..., description="ID del archivo")):
    """
    Obtiene información detallada de un archivo.
    
    Args:
        file_id: ID del archivo
        
    Returns:
        Información del archivo
    """
    try:
        file_service = get_file_service()
        file_info = await file_service.get_file_info(file_id)
        
        if file_info:
            return APIResponse(
                success=True,
                message=f"File {file_id} found",
                data=file_info.dict()
            )
        else:
            raise HTTPException(
                status_code=404,
                detail=f"File {file_id} not found"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting file info: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/files/search", response_model=APIResponse)
async def search_files(
    query: str = Query(..., description="Término de búsqueda"),
    file_type: Optional[str] = Query(None, description="Filtro por tipo"),
    min_size: Optional[int] = Query(None, ge=0, description="Tamaño mínimo en bytes"),
    max_size: Optional[int] = Query(None, ge=0, description="Tamaño máximo en bytes"),
    tags: Optional[str] = Query(None, description="Tags separados por coma"),
    limit: int = Query(50, ge=1, le=500, description="Límite de resultados")
):
    """
    Busca archivos en el peer local.
    
    Args:
        query: Término de búsqueda
        file_type: Filtro por tipo
        min_size: Tamaño mínimo
        max_size: Tamaño máximo
        tags: Tags separados por coma
        limit: Límite de resultados
        
    Returns:
        Resultados de búsqueda
    """
    try:
        file_service = get_file_service()
        
        # Convertir filtro de tipo
        type_filter = None
        if file_type:
            try:
                type_filter = FileType(file_type.lower())
            except ValueError:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid file type: {file_type}"
                )
        
        # Procesar tags
        tag_list = []
        if tags:
            tag_list = [tag.strip() for tag in tags.split(',') if tag.strip()]
        
        # Crear query de búsqueda
        search_query = SearchQuery(
            query=query,
            file_type=type_filter,
            min_size=min_size,
            max_size=max_size,
            tags=tag_list,
            limit=limit
        )
        
        # Realizar búsqueda
        result = await file_service.search_files(search_query)
        
        return APIResponse(
            success=True,
            message=f"Found {result.total_count} files in {result.query_time:.3f}s",
            data=result.dict()
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error searching files: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.post("/files/scan", response_model=APIResponse)
async def scan_files():
    """
    Fuerza un nuevo escaneo del directorio de archivos.
    
    Returns:
        Resultado del escaneo
    """
    try:
        file_service = get_file_service()
        await file_service.scan_files()
        
        stats = file_service.get_stats()
        
        return APIResponse(
            success=True,
            message=f"Scan completed - {stats['total_files']} files indexed",
            data=stats
        )
        
    except Exception as e:
        logger.error(f"Error scanning files: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@app.get("/files/stats", response_model=APIResponse)
async def get_file_stats():
    """
    Obtiene estadísticas del servicio de archivos.
    
    Returns:
        Estadísticas del servicio
    """
    try:
        file_service = get_file_service()
        stats = file_service.get_stats()
        
        return APIResponse(
            success=True,
            message="File statistics retrieved",
            data=stats
        )
        
    except Exception as e:
        logger.error(f"Error getting file stats: {e}")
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
        Estado de salud del File Service
    """
    try:
        file_service = get_file_service()
        health = file_service.get_health_status()
        
        return APIResponse(
            success=True,
            message="File Service is healthy",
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
        Información básica del File Service
    """
    return APIResponse(
        success=True,
        message="P2P File Service API",
        data={
            "service": "File Service",
            "version": "1.0.0",
            "description": "Microservicio para gestión e indexación de archivos en peer P2P",
            "endpoints": {
                "list_files": "GET /files",
                "get_file": "GET /files/{file_id}",
                "search_files": "GET /files/search",
                "scan_files": "POST /files/scan",
                "file_stats": "GET /files/stats",
                "health": "GET /health"
            }
        }
    )
