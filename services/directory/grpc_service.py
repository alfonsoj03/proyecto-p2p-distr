"""
Servicio gRPC para el Microservicio de Directorio P2P.
Implementa comunicación de alto rendimiento para operaciones de directorio.
"""

import asyncio
import logging
from datetime import datetime
from typing import Optional
import grpc
from grpc import aio as aio_grpc
from google.protobuf.timestamp_pb2 import Timestamp
from google.protobuf.empty_pb2 import Empty

# Importar stubs generados (se generan al compilar proto)
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

# Nota: Estos imports funcionarán después de compilar los archivos .proto
try:
    from proto import p2p_pb2, p2p_pb2_grpc
except ImportError:
    # Crear placeholders para desarrollo
    class p2p_pb2:
        class PeerInfo: pass
        class PeerRegistration: pass
        class PeerResponse: pass
        class PeerListResponse: pass
        class HealthResponse: pass
        class Empty: pass
    
    class p2p_pb2_grpc:
        class P2PServiceServicer: pass

from shared.models import PeerInfo, PeerStatus
from services.directory.service import get_directory_service

# Configurar logging
logger = logging.getLogger(__name__)

class DirectoryGRPCService(p2p_pb2_grpc.P2PServiceServicer):
    """
    Implementación gRPC del servicio de directorio P2P.
    Proporciona comunicación de alto rendimiento para operaciones críticas.
    """
    
    def __init__(self):
        self.directory_service = None
    
    def set_directory_service(self, service):
        """Establece referencia al servicio de directorio"""
        self.directory_service = service
    
    def _datetime_to_timestamp(self, dt: datetime) -> Timestamp:
        """Convierte datetime a Timestamp de protobuf"""
        timestamp = Timestamp()
        timestamp.FromDatetime(dt)
        return timestamp
    
    def _timestamp_to_datetime(self, timestamp: Timestamp) -> datetime:
        """Convierte Timestamp de protobuf a datetime"""
        return timestamp.ToDatetime()
    
    def _peer_info_to_grpc(self, peer_info: PeerInfo):
        """Convierte modelo PeerInfo a mensaje gRPC"""
        return p2p_pb2.PeerInfo(
            peer_id=peer_info.peer_id,
            name=peer_info.name,
            ip=peer_info.ip,
            port=peer_info.port,
            rest_port=peer_info.rest_port,
            grpc_port=peer_info.grpc_port,
            status=peer_info.status.value,
            last_seen=self._datetime_to_timestamp(peer_info.last_seen),
            files_count=peer_info.files_count,
            capabilities=peer_info.capabilities
        )
    
    def _grpc_to_peer_info(self, grpc_peer) -> PeerInfo:
        """Convierte mensaje gRPC a modelo PeerInfo"""
        return PeerInfo(
            peer_id=grpc_peer.peer_id,
            name=grpc_peer.name,
            ip=grpc_peer.ip,
            port=grpc_peer.port,
            rest_port=grpc_peer.rest_port,
            grpc_port=grpc_peer.grpc_port,
            status=PeerStatus(grpc_peer.status),
            last_seen=self._timestamp_to_datetime(grpc_peer.last_seen),
            files_count=grpc_peer.files_count,
            capabilities=list(grpc_peer.capabilities)
        )
    
    async def RegisterPeer(self, request, context):
        """
        Registra un peer en el directorio.
        
        Args:
            request: PeerRegistration con información del peer
            context: Contexto gRPC
            
        Returns:
            PeerResponse con resultado de la operación
        """
        try:
            if not self.directory_service:
                self.directory_service = get_directory_service()
            
            # Convertir mensaje gRPC a modelo
            peer_info = self._grpc_to_peer_info(request.peer_info)
            
            # Registrar peer
            success = await self.directory_service.register_peer(peer_info)
            
            # Crear respuesta
            response = p2p_pb2.PeerResponse(
                success=success,
                message=f"Peer {peer_info.peer_id} registered successfully" if success else "Registration failed",
                peer_info=self._peer_info_to_grpc(peer_info)
            )
            
            return response
            
        except Exception as e:
            logger.error(f"gRPC RegisterPeer error: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Internal error: {str(e)}")
            return p2p_pb2.PeerResponse(success=False, message="Internal error")
    
    async def UnregisterPeer(self, request, context):
        """
        Desregistra un peer del directorio.
        
        Args:
            request: PeerInfo del peer a desregistrar
            context: Contexto gRPC
            
        Returns:
            PeerResponse con resultado de la operación
        """
        try:
            if not self.directory_service:
                self.directory_service = get_directory_service()
            
            # Desregistrar peer
            success = await self.directory_service.unregister_peer(request.peer_id)
            
            # Crear respuesta
            message = f"Peer {request.peer_id} unregistered successfully" if success else "Peer not found"
            response = p2p_pb2.PeerResponse(
                success=success,
                message=message
            )
            
            return response
            
        except Exception as e:
            logger.error(f"gRPC UnregisterPeer error: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Internal error: {str(e)}")
            return p2p_pb2.PeerResponse(success=False, message="Internal error")
    
    async def GetPeers(self, request, context):
        """
        Obtiene lista de peers registrados.
        
        Args:
            request: Empty request
            context: Contexto gRPC
            
        Returns:
            PeerListResponse con lista de peers
        """
        try:
            if not self.directory_service:
                self.directory_service = get_directory_service()
            
            # Obtener peers
            peers = await self.directory_service.get_peers()
            
            # Convertir a mensajes gRPC
            grpc_peers = [self._peer_info_to_grpc(peer) for peer in peers]
            
            # Crear respuesta
            response = p2p_pb2.PeerListResponse(
                success=True,
                message=f"Found {len(peers)} peers",
                peers=grpc_peers,
                total_count=len(peers)
            )
            
            return response
            
        except Exception as e:
            logger.error(f"gRPC GetPeers error: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Internal error: {str(e)}")
            return p2p_pb2.PeerListResponse(success=False, message="Internal error")
    
    async def PingPeer(self, request, context):
        """
        Actualiza timestamp de actividad de un peer.
        
        Args:
            request: PeerInfo del peer a hacer ping
            context: Contexto gRPC
            
        Returns:
            PeerResponse con resultado de la operación
        """
        try:
            if not self.directory_service:
                self.directory_service = get_directory_service()
            
            # Ping peer
            success = await self.directory_service.ping_peer(request.peer_id)
            
            # Crear respuesta
            message = f"Peer {request.peer_id} pinged successfully" if success else "Peer not found"
            response = p2p_pb2.PeerResponse(
                success=success,
                message=message
            )
            
            return response
            
        except Exception as e:
            logger.error(f"gRPC PingPeer error: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Internal error: {str(e)}")
            return p2p_pb2.PeerResponse(success=False, message="Internal error")
    
    async def HealthCheck(self, request, context):
        """
        Verifica estado de salud del servicio.
        
        Args:
            request: Empty request
            context: Contexto gRPC
            
        Returns:
            HealthResponse con estado del servicio
        """
        try:
            if not self.directory_service:
                self.directory_service = get_directory_service()
            
            # Obtener estado de salud
            health = self.directory_service.get_health_status()
            
            # Crear respuesta
            response = p2p_pb2.HealthResponse(
                status=health.status,
                timestamp=self._datetime_to_timestamp(health.timestamp),
                uptime=health.uptime,
                version=health.version,
                services=health.services
            )
            
            return response
            
        except Exception as e:
            logger.error(f"gRPC HealthCheck error: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Internal error: {str(e)}")
            return p2p_pb2.HealthResponse(status="unhealthy")

class DirectoryGRPCServer:
    """
    Servidor gRPC para el servicio de directorio.
    Maneja la configuración y ejecución del servidor gRPC.
    """
    
    def __init__(self, port: int):
        self.port = port
        self.server = None
        self.servicer = DirectoryGRPCService()
    
    async def start_server(self, directory_service):
        """
        Inicia el servidor gRPC.
        
        Args:
            directory_service: Instancia del servicio de directorio
        """
        try:
            # Configurar servicer
            self.servicer.set_directory_service(directory_service)
            
            # Crear servidor
            self.server = aio_grpc.server()
            
            # Agregar servicer al servidor
            p2p_pb2_grpc.add_P2PServiceServicer_to_server(self.servicer, self.server)
            
            # Configurar puerto
            listen_addr = f'[::]:{self.port}'
            self.server.add_insecure_port(listen_addr)
            
            # Iniciar servidor
            await self.server.start()
            logger.info(f"Directory gRPC Server started on port {self.port}")
            
            # Esperar terminación
            await self.server.wait_for_termination()
            
        except Exception as e:
            logger.error(f"Error starting gRPC server: {e}")
            raise
    
    async def stop_server(self):
        """Detiene el servidor gRPC"""
        if self.server:
            logger.info("Stopping Directory gRPC Server...")
            await self.server.stop(grace=5)
            logger.info("Directory gRPC Server stopped")

# Instancia global del servidor gRPC
grpc_server: Optional[DirectoryGRPCServer] = None

def get_grpc_server(port: int) -> DirectoryGRPCServer:
    """Obtiene instancia del servidor gRPC"""
    global grpc_server
    if grpc_server is None:
        grpc_server = DirectoryGRPCServer(port)
    return grpc_server
