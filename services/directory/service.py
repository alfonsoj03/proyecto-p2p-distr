"""
Microservicio de Directorio P2P.
Gestiona el registro y descubrimiento de peers en la red.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException, BackgroundTasks
from concurrent.futures import ThreadPoolExecutor
import grpc
from grpc import aio as aio_grpc
import threading
import time

# Importar modelos y utilidades compartidas
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    PeerInfo, PeerStatus, APIResponse, NetworkStats,
    HealthCheck, PeerConfig
)
from shared.utils import generate_id, validate_ip_port

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DirectoryService:
    """
    Servicio de directorio para gestión de peers en red P2P.
    Mantiene registro de peers activos y facilita descubrimiento.
    """
    
    def __init__(self, config: PeerConfig):
        self.config = config
        self.peers: Dict[str, PeerInfo] = {}
        self.peer_connections: Dict[str, datetime] = {}
        self.network_stats = NetworkStats(
            total_peers=0,
            active_peers=0,
            total_files=0,
            total_size=0,
            active_transfers=0,
            network_load=0.0
        )
        self.start_time = datetime.utcnow()
        self.cleanup_task = None
        
    async def start_service(self):
        """Inicia el servicio de directorio"""
        logger.info("Starting Directory Service...")
        
        # Iniciar tarea de limpieza periódica
        self.cleanup_task = asyncio.create_task(self._periodic_cleanup())
        
        # Auto-registrar el peer local
        local_peer = PeerInfo(
            peer_id=self.config.peer_id,
            name=self.config.name,
            ip=self.config.ip,
            port=self.config.rest_port,
            rest_port=self.config.rest_port,
            grpc_port=self.config.grpc_port,
            status=PeerStatus.ONLINE,
            last_seen=datetime.utcnow(),
            files_count=0,
            capabilities=["directory", "file", "transfer"]
        )
        
        await self.register_peer(local_peer)
        logger.info(f"Directory Service started on {self.config.ip}:{self.config.rest_port}")
    
    async def stop_service(self):
        """Detiene el servicio de directorio"""
        logger.info("Stopping Directory Service...")
        
        if self.cleanup_task:
            self.cleanup_task.cancel()
            try:
                await self.cleanup_task
            except asyncio.CancelledError:
                pass
        
        # Desregistrar peer local
        if self.config.peer_id in self.peers:
            await self.unregister_peer(self.config.peer_id)
            
        logger.info("Directory Service stopped")
    
    async def register_peer(self, peer_info: PeerInfo) -> bool:
        """
        Registra un peer en el directorio.
        
        Args:
            peer_info: Información del peer a registrar
            
        Returns:
            True si se registró correctamente
        """
        try:
            # Validar información del peer
            if not validate_ip_port(peer_info.ip, peer_info.port):
                logger.error(f"Invalid IP/Port for peer {peer_info.peer_id}")
                return False
            
            # Actualizar información del peer
            peer_info.last_seen = datetime.utcnow()
            peer_info.status = PeerStatus.ONLINE
            
            # Registrar peer
            self.peers[peer_info.peer_id] = peer_info
            self.peer_connections[peer_info.peer_id] = datetime.utcnow()
            
            # Actualizar estadísticas
            await self._update_network_stats()
            
            logger.info(f"Peer registered: {peer_info.peer_id} ({peer_info.name})")
            return True
            
        except Exception as e:
            logger.error(f"Error registering peer {peer_info.peer_id}: {e}")
            return False
    
    async def unregister_peer(self, peer_id: str) -> bool:
        """
        Desregistra un peer del directorio.
        
        Args:
            peer_id: ID del peer a desregistrar
            
        Returns:
            True si se desregistró correctamente
        """
        try:
            if peer_id in self.peers:
                peer_info = self.peers[peer_id]
                peer_info.status = PeerStatus.OFFLINE
                
                del self.peers[peer_id]
                if peer_id in self.peer_connections:
                    del self.peer_connections[peer_id]
                
                # Actualizar estadísticas
                await self._update_network_stats()
                
                logger.info(f"Peer unregistered: {peer_id}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error unregistering peer {peer_id}: {e}")
            return False
    
    async def get_peers(self, status_filter: Optional[PeerStatus] = None) -> List[PeerInfo]:
        """
        Obtiene lista de peers registrados.
        
        Args:
            status_filter: Filtro por estado (opcional)
            
        Returns:
            Lista de peers
        """
        try:
            peers_list = list(self.peers.values())
            
            if status_filter:
                peers_list = [p for p in peers_list if p.status == status_filter]
            
            return peers_list
            
        except Exception as e:
            logger.error(f"Error getting peers: {e}")
            return []
    
    async def get_peer_info(self, peer_id: str) -> Optional[PeerInfo]:
        """
        Obtiene información de un peer específico.
        
        Args:
            peer_id: ID del peer
            
        Returns:
            Información del peer o None
        """
        return self.peers.get(peer_id)
    
    async def ping_peer(self, peer_id: str) -> bool:
        """
        Actualiza el timestamp de última actividad de un peer.
        
        Args:
            peer_id: ID del peer
            
        Returns:
            True si el peer existe y se actualizó
        """
        try:
            if peer_id in self.peers:
                self.peers[peer_id].last_seen = datetime.utcnow()
                self.peer_connections[peer_id] = datetime.utcnow()
                return True
            return False
            
        except Exception as e:
            logger.error(f"Error pinging peer {peer_id}: {e}")
            return False
    
    async def discover_peers(self, requesting_peer_id: str) -> List[PeerInfo]:
        """
        Descubre peers disponibles para un peer solicitante.
        
        Args:
            requesting_peer_id: ID del peer que solicita
            
        Returns:
            Lista de peers disponibles (excluyendo al solicitante)
        """
        try:
            available_peers = [
                peer for peer_id, peer in self.peers.items()
                if peer_id != requesting_peer_id and peer.status == PeerStatus.ONLINE
            ]
            
            # Ordenar por última actividad (más recientes primero)
            available_peers.sort(key=lambda p: p.last_seen, reverse=True)
            
            return available_peers
            
        except Exception as e:
            logger.error(f"Error discovering peers for {requesting_peer_id}: {e}")
            return []
    
    async def get_network_stats(self) -> NetworkStats:
        """
        Obtiene estadísticas actuales de la red.
        
        Returns:
            Estadísticas de la red
        """
        await self._update_network_stats()
        return self.network_stats
    
    async def _update_network_stats(self):
        """Actualiza estadísticas de la red"""
        try:
            active_peers = [p for p in self.peers.values() if p.status == PeerStatus.ONLINE]
            
            self.network_stats.total_peers = len(self.peers)
            self.network_stats.active_peers = len(active_peers)
            self.network_stats.total_files = sum(p.files_count for p in active_peers)
            
            # Calcular carga de red (simplificado)
            if self.network_stats.total_peers > 0:
                self.network_stats.network_load = min(
                    self.network_stats.active_transfers / max(self.network_stats.total_peers, 1),
                    1.0
                )
            else:
                self.network_stats.network_load = 0.0
                
        except Exception as e:
            logger.error(f"Error updating network stats: {e}")
    
    async def _periodic_cleanup(self):
        """
        Tarea periódica de limpieza de peers inactivos.
        Ejecuta cada 30 segundos.
        """
        while True:
            try:
                await asyncio.sleep(30)  # Esperar 30 segundos
                
                current_time = datetime.utcnow()
                inactive_threshold = timedelta(minutes=5)  # 5 minutos de inactividad
                
                inactive_peers = []
                for peer_id, peer in self.peers.items():
                    if current_time - peer.last_seen > inactive_threshold:
                        inactive_peers.append(peer_id)
                
                # Remover peers inactivos
                for peer_id in inactive_peers:
                    await self.unregister_peer(peer_id)
                    logger.info(f"Removed inactive peer: {peer_id}")
                
                if inactive_peers:
                    await self._update_network_stats()
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in periodic cleanup: {e}")
    
    def get_health_status(self) -> HealthCheck:
        """
        Obtiene estado de salud del servicio.
        
        Returns:
            Estado de salud
        """
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        
        return HealthCheck(
            status="healthy",
            timestamp=datetime.utcnow(),
            uptime=uptime,
            version="1.0.0",
            services={
                "directory": "healthy",
                "peer_registry": "healthy",
                "network_discovery": "healthy"
            }
        )

# Instancia global del servicio
directory_service: Optional[DirectoryService] = None

def get_directory_service() -> DirectoryService:
    """Obtiene instancia del servicio de directorio"""
    global directory_service
    if directory_service is None:
        raise RuntimeError("Directory service not initialized")
    return directory_service

def init_directory_service(config: PeerConfig) -> DirectoryService:
    """Inicializa el servicio de directorio"""
    global directory_service
    directory_service = DirectoryService(config)
    return directory_service
