"""
Microservicio de Transferencias P2P.
Maneja servicios ECO/DUMMY para upload y download de archivos.
"""

import asyncio
import logging
import os
import aiofiles
from datetime import datetime
from typing import Dict, Optional, AsyncIterator
from pathlib import Path
import uuid

# Importar modelos y utilidades
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    TransferRequest, TransferStatus, PeerConfig, HealthCheck,
    FileInfo
)
from shared.utils import generate_id, format_file_size

# Configurar logging
logger = logging.getLogger(__name__)

class TransferService:
    """
    Servicio de transferencias P2P.
    Implementa servicios ECO/DUMMY para upload y download de archivos.
    """
    
    def __init__(self, config: PeerConfig):
        self.config = config
        self.active_transfers: Dict[str, TransferStatus] = {}
        self.transfer_stats = {
            'total_uploads': 0,
            'total_downloads': 0,
            'bytes_uploaded': 0,
            'bytes_downloaded': 0,
            'active_transfers': 0,
            'failed_transfers': 0
        }
        self.start_time = datetime.utcnow()
        
        # Crear directorios necesarios
        self.downloads_dir = os.path.join(self.config.files_directory, 'downloads')
        self.temp_dir = os.path.join(self.config.files_directory, 'temp')
        os.makedirs(self.downloads_dir, exist_ok=True)
        os.makedirs(self.temp_dir, exist_ok=True)
    
    async def start_service(self):
        """Inicia el servicio de transferencias"""
        logger.info("Starting Transfer Service...")
        
        # Limpiar transferencias anteriores
        self.active_transfers.clear()
        
        logger.info("Transfer Service started")
    
    async def stop_service(self):
        """Detiene el servicio de transferencias"""
        logger.info("Stopping Transfer Service...")
        
        # Cancelar transferencias activas
        for transfer_id in list(self.active_transfers.keys()):
            await self.cancel_transfer(transfer_id)
        
        logger.info("Transfer Service stopped")
    
    async def initiate_download(self, file_info: FileInfo, target_path: Optional[str] = None) -> str:
        """
        Inicia descarga ECO/DUMMY de un archivo.
        
        Args:
            file_info: Información del archivo a descargar
            target_path: Ruta de destino (opcional)
            
        Returns:
            ID de la transferencia
        """
        try:
            transfer_id = generate_id()
            
            # Determinar ruta de destino
            if not target_path:
                target_path = os.path.join(self.downloads_dir, file_info.filename)
            
            # Crear estado de transferencia
            transfer_status = TransferStatus(
                transfer_id=transfer_id,
                file_id=file_info.file_id,
                status="pending",
                progress=0.0,
                bytes_transferred=0,
                total_bytes=file_info.file_size,
                speed=0.0,
                started_at=datetime.utcnow()
            )
            
            self.active_transfers[transfer_id] = transfer_status
            
            # Iniciar descarga en background
            asyncio.create_task(self._perform_dummy_download(
                transfer_id, file_info, target_path
            ))
            
            logger.info(f"Download initiated: {file_info.filename} (ID: {transfer_id})")
            return transfer_id
            
        except Exception as e:
            logger.error(f"Error initiating download: {e}")
            raise
    
    async def initiate_upload(self, file_path: str, target_peer_id: str) -> str:
        """
        Inicia upload ECO/DUMMY de un archivo.
        
        Args:
            file_path: Ruta del archivo a subir
            target_peer_id: ID del peer destino
            
        Returns:
            ID de la transferencia
        """
        try:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"File not found: {file_path}")
            
            transfer_id = generate_id()
            file_size = os.path.getsize(file_path)
            
            # Crear estado de transferencia
            transfer_status = TransferStatus(
                transfer_id=transfer_id,
                file_id=generate_id(),  # Generar ID temporal para el archivo
                status="pending",
                progress=0.0,
                bytes_transferred=0,
                total_bytes=file_size,
                speed=0.0,
                started_at=datetime.utcnow()
            )
            
            self.active_transfers[transfer_id] = transfer_status
            
            # Iniciar upload en background
            asyncio.create_task(self._perform_dummy_upload(
                transfer_id, file_path, target_peer_id
            ))
            
            logger.info(f"Upload initiated: {file_path} (ID: {transfer_id})")
            return transfer_id
            
        except Exception as e:
            logger.error(f"Error initiating upload: {e}")
            raise
    
    async def get_transfer_status(self, transfer_id: str) -> Optional[TransferStatus]:
        """
        Obtiene estado de una transferencia.
        
        Args:
            transfer_id: ID de la transferencia
            
        Returns:
            Estado de la transferencia o None si no existe
        """
        return self.active_transfers.get(transfer_id)
    
    async def cancel_transfer(self, transfer_id: str) -> bool:
        """
        Cancela una transferencia.
        
        Args:
            transfer_id: ID de la transferencia
            
        Returns:
            True si se canceló correctamente
        """
        try:
            if transfer_id in self.active_transfers:
                transfer_status = self.active_transfers[transfer_id]
                transfer_status.status = "cancelled"
                transfer_status.completed_at = datetime.utcnow()
                
                # Limpiar después de un tiempo
                asyncio.create_task(self._cleanup_transfer(transfer_id, delay=30))
                
                logger.info(f"Transfer cancelled: {transfer_id}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error cancelling transfer {transfer_id}: {e}")
            return False
    
    async def list_active_transfers(self) -> Dict[str, TransferStatus]:
        """
        Lista transferencias activas.
        
        Returns:
            Diccionario de transferencias activas
        """
        active = {
            tid: status for tid, status in self.active_transfers.items()
            if status.status in ["pending", "in_progress"]
        }
        return active
    
    async def stream_file_download(self, file_path: str, chunk_size: int = 8192) -> AsyncIterator[bytes]:
        """
        Genera stream de descarga de archivo.
        
        Args:
            file_path: Ruta del archivo
            chunk_size: Tamaño del chunk
            
        Yields:
            Chunks de datos del archivo
        """
        try:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"File not found: {file_path}")
            
            async with aiofiles.open(file_path, 'rb') as f:
                while True:
                    chunk = await f.read(chunk_size)
                    if not chunk:
                        break
                    yield chunk
                    
        except Exception as e:
            logger.error(f"Error streaming file {file_path}: {e}")
            raise
    
    async def receive_file_upload(self, filename: str, file_stream: AsyncIterator[bytes]) -> str:
        """
        Recibe upload de archivo via stream.
        
        Args:
            filename: Nombre del archivo
            file_stream: Stream de datos del archivo
            
        Returns:
            Ruta del archivo guardado
        """
        try:
            # Generar nombre único para evitar colisiones
            safe_filename = f"{uuid.uuid4().hex}_{filename}"
            file_path = os.path.join(self.downloads_dir, safe_filename)
            
            bytes_written = 0
            async with aiofiles.open(file_path, 'wb') as f:
                async for chunk in file_stream:
                    await f.write(chunk)
                    bytes_written += len(chunk)
            
            logger.info(f"File received: {filename} ({format_file_size(bytes_written)})")
            return file_path
            
        except Exception as e:
            logger.error(f"Error receiving file upload: {e}")
            raise
    
    async def _perform_dummy_download(self, transfer_id: str, file_info: FileInfo, target_path: str):
        """
        Realiza descarga ECO/DUMMY simulada.
        
        Args:
            transfer_id: ID de la transferencia
            file_info: Información del archivo
            target_path: Ruta de destino
        """
        try:
            transfer_status = self.active_transfers[transfer_id]
            transfer_status.status = "in_progress"
            
            # Simular descarga progresiva
            total_bytes = file_info.file_size
            chunk_size = 8192
            bytes_transferred = 0
            
            # Crear archivo dummy con contenido simulado
            async with aiofiles.open(target_path, 'wb') as f:
                while bytes_transferred < total_bytes:
                    # Verificar si fue cancelada
                    if transfer_status.status == "cancelled":
                        return
                    
                    # Simular chunk de datos
                    remaining = total_bytes - bytes_transferred
                    current_chunk_size = min(chunk_size, remaining)
                    
                    # Escribir datos dummy
                    dummy_data = b'D' * current_chunk_size
                    await f.write(dummy_data)
                    
                    bytes_transferred += current_chunk_size
                    
                    # Actualizar progreso
                    transfer_status.bytes_transferred = bytes_transferred
                    transfer_status.progress = bytes_transferred / total_bytes
                    
                    # Simular velocidad de transferencia
                    await asyncio.sleep(0.01)  # Simular latencia de red
            
            # Completar transferencia
            transfer_status.status = "completed"
            transfer_status.completed_at = datetime.utcnow()
            transfer_status.progress = 1.0
            
            # Actualizar estadísticas
            self.transfer_stats['total_downloads'] += 1
            self.transfer_stats['bytes_downloaded'] += total_bytes
            
            logger.info(f"Dummy download completed: {file_info.filename}")
            
            # Limpiar después de un tiempo
            asyncio.create_task(self._cleanup_transfer(transfer_id, delay=300))
            
        except Exception as e:
            logger.error(f"Error in dummy download {transfer_id}: {e}")
            transfer_status = self.active_transfers.get(transfer_id)
            if transfer_status:
                transfer_status.status = "failed"
                transfer_status.error_message = str(e)
                transfer_status.completed_at = datetime.utcnow()
                self.transfer_stats['failed_transfers'] += 1
    
    async def _perform_dummy_upload(self, transfer_id: str, file_path: str, target_peer_id: str):
        """
        Realiza upload ECO/DUMMY simulado.
        
        Args:
            transfer_id: ID de la transferencia
            file_path: Ruta del archivo
            target_peer_id: ID del peer destino
        """
        try:
            transfer_status = self.active_transfers[transfer_id]
            transfer_status.status = "in_progress"
            
            # Obtener tamaño del archivo
            total_bytes = os.path.getsize(file_path)
            chunk_size = 8192
            bytes_transferred = 0
            
            # Simular upload progresivo leyendo el archivo
            async with aiofiles.open(file_path, 'rb') as f:
                while bytes_transferred < total_bytes:
                    # Verificar si fue cancelada
                    if transfer_status.status == "cancelled":
                        return
                    
                    # Leer chunk del archivo
                    chunk = await f.read(chunk_size)
                    if not chunk:
                        break
                    
                    bytes_transferred += len(chunk)
                    
                    # Actualizar progreso
                    transfer_status.bytes_transferred = bytes_transferred
                    transfer_status.progress = bytes_transferred / total_bytes
                    
                    # Simular envío de datos
                    await asyncio.sleep(0.01)  # Simular latencia de red
            
            # Completar transferencia
            transfer_status.status = "completed"
            transfer_status.completed_at = datetime.utcnow()
            transfer_status.progress = 1.0
            
            # Actualizar estadísticas
            self.transfer_stats['total_uploads'] += 1
            self.transfer_stats['bytes_uploaded'] += total_bytes
            
            logger.info(f"Dummy upload completed: {file_path} -> {target_peer_id}")
            
            # Limpiar después de un tiempo
            asyncio.create_task(self._cleanup_transfer(transfer_id, delay=300))
            
        except Exception as e:
            logger.error(f"Error in dummy upload {transfer_id}: {e}")
            transfer_status = self.active_transfers.get(transfer_id)
            if transfer_status:
                transfer_status.status = "failed"
                transfer_status.error_message = str(e)
                transfer_status.completed_at = datetime.utcnow()
                self.transfer_stats['failed_transfers'] += 1
    
    async def _cleanup_transfer(self, transfer_id: str, delay: int = 0):
        """
        Limpia una transferencia completada después de un delay.
        
        Args:
            transfer_id: ID de la transferencia
            delay: Delay en segundos antes de limpiar
        """
        try:
            if delay > 0:
                await asyncio.sleep(delay)
            
            if transfer_id in self.active_transfers:
                del self.active_transfers[transfer_id]
                logger.debug(f"Cleaned up transfer: {transfer_id}")
                
        except Exception as e:
            logger.error(f"Error cleaning up transfer {transfer_id}: {e}")
    
    def get_stats(self) -> Dict:
        """Obtiene estadísticas del servicio"""
        # Actualizar conteo de transferencias activas
        active_count = len([
            t for t in self.active_transfers.values()
            if t.status in ["pending", "in_progress"]
        ])
        self.transfer_stats['active_transfers'] = active_count
        
        return self.transfer_stats.copy()
    
    def get_health_status(self) -> HealthCheck:
        """
        Obtiene estado de salud del servicio.
        
        Returns:
            Estado de salud
        """
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        
        # Determinar estado basado en transferencias fallidas
        status = "healthy"
        if self.transfer_stats['failed_transfers'] > 10:
            status = "degraded"
        
        return HealthCheck(
            status=status,
            timestamp=datetime.utcnow(),
            uptime=uptime,
            version="1.0.0",
            services={
                "file_download": "healthy",
                "file_upload": "healthy",
                "transfer_management": "healthy"
            }
        )

# Instancia global del servicio
transfer_service: Optional[TransferService] = None

def get_transfer_service() -> TransferService:
    """Obtiene instancia del servicio de transferencias"""
    global transfer_service
    if transfer_service is None:
        raise RuntimeError("Transfer service not initialized")
    return transfer_service

def init_transfer_service(config: PeerConfig) -> TransferService:
    """Inicializa el servicio de transferencias"""
    global transfer_service
    transfer_service = TransferService(config)
    return transfer_service
