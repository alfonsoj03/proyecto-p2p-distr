"""
Modelos de datos compartidos para el sistema P2P.
Define las estructuras de datos utilizadas en toda la aplicación.
"""

from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
from datetime import datetime
from enum import Enum

class PeerStatus(str, Enum):
    """Estados posibles de un peer"""
    ONLINE = "online"
    OFFLINE = "offline"
    CONNECTING = "connecting"
    DISCONNECTING = "disconnecting"

class FileType(str, Enum):
    """Tipos de archivo soportados"""
    DOCUMENT = "document"
    IMAGE = "image"
    VIDEO = "video"
    AUDIO = "audio"
    ARCHIVE = "archive"
    OTHER = "other"

class TransferStatus(str, Enum):
    """Estados de transferencia"""
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

class PeerInfo(BaseModel):
    """Información de un peer en la red"""
    peer_id: str = Field(..., description="ID único del peer")
    name: str = Field(..., description="Nombre del peer")
    ip: str = Field(..., description="Dirección IP")
    port: int = Field(..., description="Puerto de servicio")
    rest_port: int = Field(..., description="Puerto REST API")
    grpc_port: int = Field(..., description="Puerto gRPC")
    status: PeerStatus = Field(default=PeerStatus.ONLINE, description="Estado del peer")
    last_seen: datetime = Field(default_factory=datetime.utcnow, description="Última vez visto")
    files_count: int = Field(default=0, description="Número de archivos compartidos")
    capabilities: List[str] = Field(default_factory=list, description="Capacidades del peer")

class FileInfo(BaseModel):
    """Información de un archivo en el sistema"""
    file_id: str = Field(..., description="ID único del archivo")
    filename: str = Field(..., description="Nombre del archivo")
    file_path: str = Field(..., description="Ruta del archivo")
    file_size: int = Field(..., description="Tamaño en bytes")
    file_type: FileType = Field(..., description="Tipo de archivo")
    mime_type: str = Field(..., description="Tipo MIME")
    checksum: str = Field(..., description="Hash MD5/SHA256 del archivo")
    owner_peer_id: str = Field(..., description="ID del peer propietario")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Fecha de creación")
    modified_at: datetime = Field(default_factory=datetime.utcnow, description="Última modificación")
    download_count: int = Field(default=0, description="Número de descargas")
    tags: List[str] = Field(default_factory=list, description="Etiquetas del archivo")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Metadatos adicionales")

class SearchQuery(BaseModel):
    """Query de búsqueda de archivos"""
    query: str = Field(..., description="Término de búsqueda")
    file_type: Optional[FileType] = Field(default=None, description="Filtro por tipo")
    min_size: Optional[int] = Field(default=None, description="Tamaño mínimo en bytes")
    max_size: Optional[int] = Field(default=None, description="Tamaño máximo en bytes")
    peer_id: Optional[str] = Field(default=None, description="Filtro por peer")
    tags: List[str] = Field(default_factory=list, description="Filtro por etiquetas")
    limit: int = Field(default=50, description="Límite de resultados")

class SearchResult(BaseModel):
    """Resultado de búsqueda"""
    files: List[FileInfo] = Field(..., description="Lista de archivos encontrados")
    total_count: int = Field(..., description="Total de archivos encontrados")
    query_time: float = Field(..., description="Tiempo de búsqueda en segundos")
    searched_peers: List[str] = Field(..., description="Peers consultados")

class TransferRequest(BaseModel):
    """Solicitud de transferencia de archivo"""
    file_id: str = Field(..., description="ID del archivo a transferir")
    source_peer_id: str = Field(..., description="Peer origen")
    target_peer_id: str = Field(..., description="Peer destino")
    transfer_type: str = Field(..., description="Tipo de transferencia (upload/download)")
    chunk_size: int = Field(default=8192, description="Tamaño del chunk en bytes")
    priority: int = Field(default=1, description="Prioridad de la transferencia")

class TransferStatus(BaseModel):
    """Estado de transferencia"""
    transfer_id: str = Field(..., description="ID único de la transferencia")
    file_id: str = Field(..., description="ID del archivo")
    status: TransferStatus = Field(..., description="Estado actual")
    progress: float = Field(default=0.0, description="Progreso (0.0-1.0)")
    bytes_transferred: int = Field(default=0, description="Bytes transferidos")
    total_bytes: int = Field(..., description="Total de bytes")
    speed: float = Field(default=0.0, description="Velocidad en bytes/segundo")
    started_at: datetime = Field(default_factory=datetime.utcnow, description="Inicio")
    completed_at: Optional[datetime] = Field(default=None, description="Finalización")
    error_message: Optional[str] = Field(default=None, description="Mensaje de error")

class PeerConfig(BaseModel):
    """Configuración de un peer"""
    peer_id: str = Field(..., description="ID único del peer")
    name: str = Field(..., description="Nombre del peer")
    ip: str = Field(default="0.0.0.0", description="IP de listening")
    rest_port: int = Field(..., description="Puerto REST")
    grpc_port: int = Field(..., description="Puerto gRPC")
    files_directory: str = Field(..., description="Directorio de archivos")
    friend_peers: List[str] = Field(default_factory=list, description="URLs de peers amigos")
    backup_peer: Optional[str] = Field(default=None, description="Peer de respaldo")
    max_connections: int = Field(default=100, description="Máximo de conexiones")
    enable_auto_discovery: bool = Field(default=True, description="Descubrimiento automático")
    log_level: str = Field(default="INFO", description="Nivel de logging")

class NetworkStats(BaseModel):
    """Estadísticas de la red P2P"""
    total_peers: int = Field(..., description="Total de peers")
    active_peers: int = Field(..., description="Peers activos")
    total_files: int = Field(..., description="Total de archivos")
    total_size: int = Field(..., description="Tamaño total en bytes")
    active_transfers: int = Field(..., description="Transferencias activas")
    network_load: float = Field(..., description="Carga de red (0.0-1.0)")

class HealthCheck(BaseModel):
    """Respuesta de health check"""
    status: str = Field(default="healthy", description="Estado del servicio")
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    uptime: float = Field(..., description="Tiempo de actividad en segundos")
    version: str = Field(default="1.0.0", description="Versión del servicio")
    services: Dict[str, str] = Field(default_factory=dict, description="Estado de microservicios")

class APIResponse(BaseModel):
    """Respuesta estándar de API"""
    success: bool = Field(..., description="Éxito de la operación")
    message: str = Field(default="", description="Mensaje descriptivo")
    data: Optional[Any] = Field(default=None, description="Datos de respuesta")
    error: Optional[str] = Field(default=None, description="Mensaje de error")
    timestamp: datetime = Field(default_factory=datetime.utcnow)
