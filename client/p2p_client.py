"""
Cliente P2P (PCliente) para comunicación entre peers.
Maneja conexiones REST y gRPC con otros nodos de la red.
"""

import asyncio
import logging
from typing import Dict, List, Optional, Union, Any
import httpx
import grpc
from grpc import aio as aio_grpc
from datetime import datetime
import json

# Importar modelos y utilidades
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from shared.models import (
    PeerInfo, PeerStatus, FileInfo, SearchQuery, SearchResult,
    TransferRequest, APIResponse, PeerConfig
)
from shared.utils import parse_peer_url, AsyncTimer

# Imports para gRPC (se compilarán después)
try:
    from proto import p2p_pb2, p2p_pb2_grpc
except ImportError:
    # Placeholders para desarrollo
    class p2p_pb2:
        class PeerInfo: pass
        class SearchRequest: pass
        class FileQuery: pass
        class Empty: pass
    
    class p2p_pb2_grpc:
        class P2PServiceStub: pass

# Configurar logging
logger = logging.getLogger(__name__)

class P2PClient:
    """
    Cliente P2P para comunicación con otros nodos de la red.
    Soporta tanto REST API como gRPC para diferentes tipos de operaciones.
    """
    
    def __init__(self, local_peer_config: PeerConfig):
        self.config = local_peer_config
        self.known_peers: Dict[str, PeerInfo] = {}
        self.active_connections: Dict[str, Any] = {}
        self.http_client = None
        self.grpc_channels: Dict[str, aio_grpc.Channel] = {}
        
    async def start_client(self):
        """Inicia el cliente P2P"""
        logger.info("Starting P2P Client...")
        
        # Inicializar cliente HTTP
        timeout = httpx.Timeout(10.0, connect=5.0)
        self.http_client = httpx.AsyncClient(timeout=timeout)
        
        # Conectar a peers amigos si están configurados
        if self.config.friend_peers:
            await self._connect_to_friends()
        
        logger.info("P2P Client started")
    
    async def stop_client(self):
        """Detiene el cliente P2P"""
        logger.info("Stopping P2P Client...")
        
        # Cerrar cliente HTTP
        if self.http_client:
            await self.http_client.aclose()
        
        # Cerrar canales gRPC
        for channel in self.grpc_channels.values():
            await channel.close()
        
        logger.info("P2P Client stopped")
    
    # === Métodos REST ===
    
    async def register_with_peer(self, target_peer_url: str) -> bool:
        """
        Se registra con un peer específico via REST.
        
        Args:
            target_peer_url: URL del peer objetivo
            
        Returns:
            True si se registró exitosamente
        """
        try:
            # Crear información del peer local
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
            
            # Hacer petición de registro
            url = f"{target_peer_url}/peers/register"
            response = await self.http_client.post(
                url,
                json=local_peer.dict(),
                headers={"Content-Type": "application/json"}
            )
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    logger.info(f"Successfully registered with peer: {target_peer_url}")
                    return True
            
            logger.warning(f"Failed to register with peer {target_peer_url}: {response.status_code}")
            return False
            
        except Exception as e:
            logger.error(f"Error registering with peer {target_peer_url}: {e}")
            return False
    
    async def discover_peers_rest(self, directory_peer_url: str) -> List[PeerInfo]:
        """
        Descubre peers usando REST API.
        
        Args:
            directory_peer_url: URL del peer directorio
            
        Returns:
            Lista de peers descubiertos
        """
        try:
            url = f"{directory_peer_url}/discovery/peers"
            params = {"requesting_peer_id": self.config.peer_id}
            
            response = await self.http_client.get(url, params=params)
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    peers_data = result.get("data", [])
                    peers = [PeerInfo(**peer_data) for peer_data in peers_data]
                    
                    # Actualizar peers conocidos
                    for peer in peers:
                        self.known_peers[peer.peer_id] = peer
                    
                    logger.info(f"Discovered {len(peers)} peers via REST")
                    return peers
            
            return []
            
        except Exception as e:
            logger.error(f"Error discovering peers via REST: {e}")
            return []
    
    async def search_files_rest(self, peer_url: str, query: SearchQuery) -> SearchResult:
        """
        Busca archivos en un peer usando REST API.
        
        Args:
            peer_url: URL del peer objetivo
            query: Consulta de búsqueda
            
        Returns:
            Resultados de la búsqueda
        """
        try:
            url = f"{peer_url}/files/search"
            params = query.dict(exclude_none=True)
            
            response = await self.http_client.get(url, params=params)
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    search_data = result.get("data", {})
                    return SearchResult(**search_data)
            
            return SearchResult(
                files=[],
                total_count=0,
                query_time=0.0,
                searched_peers=[]
            )
            
        except Exception as e:
            logger.error(f"Error searching files via REST: {e}")
            return SearchResult(
                files=[],
                total_count=0,
                query_time=0.0,
                searched_peers=[]
            )
    
    async def get_file_info_rest(self, peer_url: str, file_id: str) -> Optional[FileInfo]:
        """
        Obtiene información de archivo usando REST API.
        
        Args:
            peer_url: URL del peer objetivo
            file_id: ID del archivo
            
        Returns:
            Información del archivo o None
        """
        try:
            url = f"{peer_url}/files/{file_id}"
            
            response = await self.http_client.get(url)
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    file_data = result.get("data")
                    if file_data:
                        return FileInfo(**file_data)
            
            return None
            
        except Exception as e:
            logger.error(f"Error getting file info via REST: {e}")
            return None
    
    # === Métodos gRPC ===
    
    async def _get_grpc_channel(self, peer_ip: str, peer_grpc_port: int) -> aio_grpc.Channel:
        """
        Obtiene canal gRPC para un peer.
        
        Args:
            peer_ip: IP del peer
            peer_grpc_port: Puerto gRPC del peer
            
        Returns:
            Canal gRPC
        """
        peer_key = f"{peer_ip}:{peer_grpc_port}"
        
        if peer_key not in self.grpc_channels:
            # Crear nuevo canal
            channel = aio_grpc.insecure_channel(f"{peer_ip}:{peer_grpc_port}")
            self.grpc_channels[peer_key] = channel
            
        return self.grpc_channels[peer_key]
    
    async def register_with_peer_grpc(self, peer_ip: str, peer_grpc_port: int) -> bool:
        """
        Se registra con un peer usando gRPC.
        
        Args:
            peer_ip: IP del peer objetivo
            peer_grpc_port: Puerto gRPC del peer objetivo
            
        Returns:
            True si se registró exitosamente
        """
        try:
            channel = await self._get_grpc_channel(peer_ip, peer_grpc_port)
            stub = p2p_pb2_grpc.P2PServiceStub(channel)
            
            # Crear petición de registro
            local_peer_grpc = p2p_pb2.PeerInfo(
                peer_id=self.config.peer_id,
                name=self.config.name,
                ip=self.config.ip,
                port=self.config.rest_port,
                rest_port=self.config.rest_port,
                grpc_port=self.config.grpc_port,
                status="online",
                files_count=0,
                capabilities=["directory", "file", "transfer"]
            )
            
            request = p2p_pb2.PeerRegistration(
                peer_info=local_peer_grpc,
                friend_peers=self.config.friend_peers
            )
            
            # Hacer petición
            response = await stub.RegisterPeer(request, timeout=10)
            
            if response.success:
                logger.info(f"Successfully registered with peer via gRPC: {peer_ip}:{peer_grpc_port}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error registering with peer via gRPC: {e}")
            return False
    
    async def discover_peers_grpc(self, peer_ip: str, peer_grpc_port: int) -> List[PeerInfo]:
        """
        Descubre peers usando gRPC.
        
        Args:
            peer_ip: IP del peer directorio
            peer_grpc_port: Puerto gRPC del peer directorio
            
        Returns:
            Lista de peers descubiertos
        """
        try:
            channel = await self._get_grpc_channel(peer_ip, peer_grpc_port)
            stub = p2p_pb2_grpc.P2PServiceStub(channel)
            
            # Hacer petición
            response = await stub.GetPeers(p2p_pb2.Empty(), timeout=10)
            
            if response.success:
                peers = []
                for peer_grpc in response.peers:
                    peer = PeerInfo(
                        peer_id=peer_grpc.peer_id,
                        name=peer_grpc.name,
                        ip=peer_grpc.ip,
                        port=peer_grpc.port,
                        rest_port=peer_grpc.rest_port,
                        grpc_port=peer_grpc.grpc_port,
                        status=PeerStatus(peer_grpc.status),
                        files_count=peer_grpc.files_count,
                        capabilities=list(peer_grpc.capabilities)
                    )
                    peers.append(peer)
                    self.known_peers[peer.peer_id] = peer
                
                logger.info(f"Discovered {len(peers)} peers via gRPC")
                return peers
            
            return []
            
        except Exception as e:
            logger.error(f"Error discovering peers via gRPC: {e}")
            return []
    
    # === Métodos de búsqueda distribuida ===
    
    async def search_network(self, query: SearchQuery) -> SearchResult:
        """
        Busca archivos en toda la red P2P.
        
        Args:
            query: Consulta de búsqueda
            
        Returns:
            Resultados agregados de todos los peers
        """
        async with AsyncTimer() as timer:
            all_files = []
            searched_peers = []
            
            # Buscar en todos los peers conocidos
            tasks = []
            for peer_id, peer_info in self.known_peers.items():
                if peer_info.status == PeerStatus.ONLINE:
                    peer_url = f"http://{peer_info.ip}:{peer_info.rest_port}"
                    task = self.search_files_rest(peer_url, query)
                    tasks.append((peer_id, task))
            
            # Ejecutar búsquedas en paralelo
            if tasks:
                results = await asyncio.gather(
                    *[task for _, task in tasks],
                    return_exceptions=True
                )
                
                for (peer_id, _), result in zip(tasks, results):
                    if isinstance(result, SearchResult):
                        all_files.extend(result.files)
                        searched_peers.append(peer_id)
                    elif isinstance(result, Exception):
                        logger.warning(f"Search failed for peer {peer_id}: {result}")
            
            # Eliminar duplicados (mismo checksum)
            unique_files = {}
            for file_info in all_files:
                if file_info.checksum and file_info.checksum not in unique_files:
                    unique_files[file_info.checksum] = file_info
                elif not file_info.checksum:
                    # Si no hay checksum, usar path como clave
                    key = f"{file_info.owner_peer_id}:{file_info.file_path}"
                    unique_files[key] = file_info
            
            final_files = list(unique_files.values())
            
            # Ordenar por relevancia
            if query.query:
                query_lower = query.query.lower()
                final_files.sort(
                    key=lambda f: (
                        query_lower in f.filename.lower(),
                        f.download_count,
                        f.modified_at
                    ),
                    reverse=True
                )
            
            # Aplicar límite
            if query.limit > 0:
                final_files = final_files[:query.limit]
            
            return SearchResult(
                files=final_files,
                total_count=len(final_files),
                query_time=timer.elapsed,
                searched_peers=searched_peers
            )
    
    async def _connect_to_friends(self):
        """Conecta con peers amigos configurados"""
        try:
            for friend_url in self.config.friend_peers:
                success = await self.register_with_peer(friend_url)
                if success:
                    # Descubrir más peers a través de este amigo
                    peers = await self.discover_peers_rest(friend_url)
                    logger.info(f"Connected to friend peer: {friend_url}, discovered {len(peers)} peers")
                else:
                    logger.warning(f"Failed to connect to friend peer: {friend_url}")
                    
        except Exception as e:
            logger.error(f"Error connecting to friend peers: {e}")
    
    async def ping_peer(self, peer_info: PeerInfo) -> bool:
        """
        Hace ping a un peer para verificar conectividad.
        
        Args:
            peer_info: Información del peer
            
        Returns:
            True si el peer responde
        """
        try:
            # Intentar ping via REST
            peer_url = f"http://{peer_info.ip}:{peer_info.rest_port}"
            url = f"{peer_url}/health"
            
            response = await self.http_client.get(url, timeout=5.0)
            
            if response.status_code == 200:
                # Actualizar último contacto
                peer_info.last_seen = datetime.utcnow()
                self.known_peers[peer_info.peer_id] = peer_info
                return True
            
            return False
            
        except Exception as e:
            logger.debug(f"Ping failed for peer {peer_info.peer_id}: {e}")
            return False
    
    async def update_peer_status(self):
        """Actualiza el estado de todos los peers conocidos"""
        tasks = []
        for peer_info in list(self.known_peers.values()):
            if peer_info.peer_id != self.config.peer_id:
                task = self.ping_peer(peer_info)
                tasks.append((peer_info.peer_id, task))
        
        if tasks:
            results = await asyncio.gather(
                *[task for _, task in tasks],
                return_exceptions=True
            )
            
            offline_peers = []
            for (peer_id, _), result in zip(tasks, results):
                if not result or isinstance(result, Exception):
                    offline_peers.append(peer_id)
            
            # Marcar peers offline como desconectados
            for peer_id in offline_peers:
                if peer_id in self.known_peers:
                    self.known_peers[peer_id].status = PeerStatus.OFFLINE
            
            logger.info(f"Updated peer status: {len(offline_peers)} peers offline")

# Instancia global del cliente
p2p_client: Optional[P2PClient] = None

def get_p2p_client() -> P2PClient:
    """Obtiene instancia del cliente P2P"""
    global p2p_client
    if p2p_client is None:
        raise RuntimeError("P2P client not initialized")
    return p2p_client

def init_p2p_client(config: PeerConfig) -> P2PClient:
    """Inicializa el cliente P2P"""
    global p2p_client
    p2p_client = P2PClient(config)
    return p2p_client
