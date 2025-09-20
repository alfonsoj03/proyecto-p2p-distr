"""
Microservicio de Archivos P2P.
Gestiona indexación, búsqueda y metadatos de archivos en el peer local.
"""

import asyncio
import logging
from datetime import datetime
from typing import Dict, List, Optional, Set
from pathlib import Path
import os
import threading
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

# Importar modelos y utilidades compartidas
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.models import (
    FileInfo, FileType, SearchQuery, SearchResult,
    PeerConfig, HealthCheck
)
from shared.utils import (
    generate_id, scan_directory, get_file_info,
    determine_file_type, calculate_file_hash
)

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class FileWatcher(FileSystemEventHandler):
    """
    Monitor de cambios en el sistema de archivos.
    Detecta automáticamente archivos agregados, modificados o eliminados.
    """
    
    def __init__(self, file_service):
        self.file_service = file_service
        
    def on_created(self, event):
        """Archivo creado"""
        if not event.is_directory:
            asyncio.create_task(self.file_service.add_file(event.src_path))
            
    def on_modified(self, event):
        """Archivo modificado"""
        if not event.is_directory:
            asyncio.create_task(self.file_service.update_file(event.src_path))
            
    def on_deleted(self, event):
        """Archivo eliminado"""
        if not event.is_directory:
            asyncio.create_task(self.file_service.remove_file(event.src_path))

class FileService:
    """
    Servicio de gestión de archivos para peer P2P.
    Maneja indexación, búsqueda y metadatos de archivos locales.
    """
    
    def __init__(self, config: PeerConfig):
        self.config = config
        self.files_index: Dict[str, FileInfo] = {}
        self.file_paths: Dict[str, str] = {}  # path -> file_id mapping
        self.tags_index: Dict[str, Set[str]] = {}  # tag -> set of file_ids
        self.type_index: Dict[FileType, Set[str]] = {}  # type -> set of file_ids
        
        self.start_time = datetime.utcnow()
        self.file_watcher = None
        self.observer = None
        
        # Estadísticas
        self.stats = {
            'total_files': 0,
            'total_size': 0,
            'files_by_type': {},
            'last_scan': None,
            'scan_count': 0
        }
        
    async def start_service(self):
        """Inicia el servicio de archivos"""
        logger.info("Starting File Service...")
        
        # Crear directorio si no existe
        os.makedirs(self.config.files_directory, exist_ok=True)
        
        # Escaneo inicial de archivos
        await self.scan_files()
        
        # Iniciar monitor de archivos
        await self.start_file_watcher()
        
        logger.info(f"File Service started - {self.stats['total_files']} files indexed")
    
    async def stop_service(self):
        """Detiene el servicio de archivos"""
        logger.info("Stopping File Service...")
        
        # Detener monitor de archivos
        if self.observer:
            self.observer.stop()
            self.observer.join()
            
        logger.info("File Service stopped")
    
    async def scan_files(self):
        """
        Escanea el directorio de archivos y actualiza el índice.
        """
        try:
            logger.info(f"Scanning files in: {self.config.files_directory}")
            
            # Limpiar índices
            self.files_index.clear()
            self.file_paths.clear()
            self.tags_index.clear()
            self.type_index.clear()
            
            # Escanear directorio
            files_info = scan_directory(self.config.files_directory, recursive=True)
            
            # Indexar archivos encontrados
            for file_info in files_info:
                await self._index_file(file_info)
            
            # Actualizar estadísticas
            await self._update_stats()
            
            self.stats['last_scan'] = datetime.utcnow()
            self.stats['scan_count'] += 1
            
            logger.info(f"Scan completed - {len(self.files_index)} files indexed")
            
        except Exception as e:
            logger.error(f"Error scanning files: {e}")
    
    async def add_file(self, file_path: str) -> Optional[str]:
        """
        Agrega un archivo al índice.
        
        Args:
            file_path: Ruta del archivo
            
        Returns:
            ID del archivo agregado o None si hay error
        """
        try:
            file_info_dict = get_file_info(file_path)
            if file_info_dict:
                file_id = await self._index_file(file_info_dict)
                await self._update_stats()
                logger.info(f"File added: {file_path} (ID: {file_id})")
                return file_id
            return None
            
        except Exception as e:
            logger.error(f"Error adding file {file_path}: {e}")
            return None
    
    async def update_file(self, file_path: str) -> Optional[str]:
        """
        Actualiza información de un archivo en el índice.
        
        Args:
            file_path: Ruta del archivo
            
        Returns:
            ID del archivo actualizado o None si hay error
        """
        try:
            # Buscar archivo existente por ruta
            file_id = self.file_paths.get(file_path)
            
            if file_id and os.path.exists(file_path):
                # Actualizar información
                file_info_dict = get_file_info(file_path)
                if file_info_dict:
                    # Mantener el mismo ID
                    file_info_dict['file_id'] = file_id
                    await self._index_file(file_info_dict)
                    await self._update_stats()
                    logger.info(f"File updated: {file_path}")
                    return file_id
            
            return None
            
        except Exception as e:
            logger.error(f"Error updating file {file_path}: {e}")
            return None
    
    async def remove_file(self, file_path: str) -> bool:
        """
        Elimina un archivo del índice.
        
        Args:
            file_path: Ruta del archivo
            
        Returns:
            True si se eliminó correctamente
        """
        try:
            file_id = self.file_paths.get(file_path)
            
            if file_id and file_id in self.files_index:
                file_info = self.files_index[file_id]
                
                # Remover de índices
                del self.files_index[file_id]
                del self.file_paths[file_path]
                
                # Remover de índice de tags
                for tag in file_info.tags:
                    if tag in self.tags_index:
                        self.tags_index[tag].discard(file_id)
                        if not self.tags_index[tag]:
                            del self.tags_index[tag]
                
                # Remover de índice de tipos
                if file_info.file_type in self.type_index:
                    self.type_index[file_info.file_type].discard(file_id)
                    if not self.type_index[file_info.file_type]:
                        del self.type_index[file_info.file_type]
                
                await self._update_stats()
                logger.info(f"File removed: {file_path}")
                return True
                
            return False
            
        except Exception as e:
            logger.error(f"Error removing file {file_path}: {e}")
            return False
    
    async def search_files(self, query: SearchQuery) -> SearchResult:
        """
        Busca archivos según criterios especificados.
        
        Args:
            query: Criterios de búsqueda
            
        Returns:
            Resultados de la búsqueda
        """
        start_time = asyncio.get_event_loop().time()
        
        try:
            matching_files = []
            
            # Obtener todos los archivos o filtrar por tipo
            candidates = set()
            
            if query.file_type and query.file_type in self.type_index:
                candidates = self.type_index[query.file_type].copy()
            else:
                candidates = set(self.files_index.keys())
            
            # Filtrar por tags si se especifican
            if query.tags:
                for tag in query.tags:
                    if tag in self.tags_index:
                        candidates &= self.tags_index[tag]
                    else:
                        candidates.clear()
                        break
            
            # Aplicar filtros de búsqueda
            for file_id in candidates:
                file_info = self.files_index[file_id]
                
                # Filtro por texto
                if query.query:
                    query_lower = query.query.lower()
                    if (query_lower not in file_info.filename.lower() and
                        not any(query_lower in tag.lower() for tag in file_info.tags)):
                        continue
                
                # Filtro por tamaño
                if query.min_size and file_info.file_size < query.min_size:
                    continue
                if query.max_size and file_info.file_size > query.max_size:
                    continue
                
                matching_files.append(file_info)
            
            # Ordenar por relevancia (nombre, luego por fecha)
            matching_files.sort(
                key=lambda f: (
                    query.query.lower() in f.filename.lower() if query.query else True,
                    f.modified_at
                ),
                reverse=True
            )
            
            # Aplicar límite
            if query.limit > 0:
                matching_files = matching_files[:query.limit]
            
            # Calcular tiempo de búsqueda
            query_time = asyncio.get_event_loop().time() - start_time
            
            return SearchResult(
                files=matching_files,
                total_count=len(matching_files),
                query_time=query_time,
                searched_peers=[self.config.peer_id]
            )
            
        except Exception as e:
            logger.error(f"Error searching files: {e}")
            return SearchResult(
                files=[],
                total_count=0,
                query_time=0.0,
                searched_peers=[self.config.peer_id]
            )
    
    async def get_file_info(self, file_id: str) -> Optional[FileInfo]:
        """
        Obtiene información de un archivo específico.
        
        Args:
            file_id: ID del archivo
            
        Returns:
            Información del archivo o None si no existe
        """
        return self.files_index.get(file_id)
    
    async def get_all_files(self, file_type: Optional[FileType] = None,
                           limit: int = 100, offset: int = 0) -> List[FileInfo]:
        """
        Obtiene lista de archivos.
        
        Args:
            file_type: Filtro opcional por tipo
            limit: Número máximo de archivos a retornar
            offset: Offset para paginación
            
        Returns:
            Lista de archivos
        """
        try:
            files = list(self.files_index.values())
            
            # Filtrar por tipo si se especifica
            if file_type:
                files = [f for f in files if f.file_type == file_type]
            
            # Ordenar por fecha de modificación (más recientes primero)
            files.sort(key=lambda f: f.modified_at, reverse=True)
            
            # Aplicar paginación
            start_idx = offset
            end_idx = offset + limit
            
            return files[start_idx:end_idx]
            
        except Exception as e:
            logger.error(f"Error getting files: {e}")
            return []
    
    async def start_file_watcher(self):
        """Inicia el monitor de cambios en archivos"""
        try:
            if not os.path.exists(self.config.files_directory):
                return
                
            self.file_watcher = FileWatcher(self)
            self.observer = Observer()
            self.observer.schedule(
                self.file_watcher,
                self.config.files_directory,
                recursive=True
            )
            self.observer.start()
            
            logger.info("File watcher started")
            
        except Exception as e:
            logger.error(f"Error starting file watcher: {e}")
    
    async def _index_file(self, file_info_dict: Dict) -> str:
        """
        Indexa un archivo en las estructuras de datos.
        
        Args:
            file_info_dict: Información del archivo
            
        Returns:
            ID del archivo indexado
        """
        try:
            # Generar ID si no existe
            file_id = file_info_dict.get('file_id', generate_id())
            
            # Crear objeto FileInfo
            file_info = FileInfo(
                file_id=file_id,
                filename=file_info_dict['filename'],
                file_path=file_info_dict['file_path'],
                file_size=file_info_dict['file_size'],
                file_type=FileType(determine_file_type(file_info_dict['file_path'])),
                mime_type=file_info_dict['mime_type'],
                checksum=file_info_dict['checksum'] or "",
                owner_peer_id=self.config.peer_id,
                created_at=file_info_dict['created_at'],
                modified_at=file_info_dict['modified_at'],
                download_count=0,
                tags=[],
                metadata={}
            )
            
            # Indexar en estructuras principales
            self.files_index[file_id] = file_info
            self.file_paths[file_info.file_path] = file_id
            
            # Indexar por tipo
            if file_info.file_type not in self.type_index:
                self.type_index[file_info.file_type] = set()
            self.type_index[file_info.file_type].add(file_id)
            
            # Indexar por tags (si se agregan en el futuro)
            for tag in file_info.tags:
                if tag not in self.tags_index:
                    self.tags_index[tag] = set()
                self.tags_index[tag].add(file_id)
            
            return file_id
            
        except Exception as e:
            logger.error(f"Error indexing file: {e}")
            raise
    
    async def _update_stats(self):
        """Actualiza estadísticas del servicio"""
        try:
            self.stats['total_files'] = len(self.files_index)
            self.stats['total_size'] = sum(f.file_size for f in self.files_index.values())
            
            # Estadísticas por tipo
            self.stats['files_by_type'] = {}
            for file_type, file_ids in self.type_index.items():
                self.stats['files_by_type'][file_type.value] = len(file_ids)
                
        except Exception as e:
            logger.error(f"Error updating stats: {e}")
    
    def get_stats(self) -> Dict:
        """Obtiene estadísticas del servicio"""
        return self.stats.copy()
    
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
                "file_indexing": "healthy",
                "file_search": "healthy",
                "file_watcher": "healthy" if self.observer and self.observer.is_alive() else "stopped"
            }
        )

# Instancia global del servicio
file_service: Optional[FileService] = None

def get_file_service() -> FileService:
    """Obtiene instancia del servicio de archivos"""
    global file_service
    if file_service is None:
        raise RuntimeError("File service not initialized")
    return file_service

def init_file_service(config: PeerConfig) -> FileService:
    """Inicializa el servicio de archivos"""
    global file_service
    file_service = FileService(config)
    return file_service

# ------------------------------
# API SIMPLE EN MEMORIA (sin modelos)
# ------------------------------
# Índice simple en memoria por proceso (un proceso = un nodo)
_SIMPLE_INDEX: List[dict] = []

def indexar(paths: List[str]) -> int:
    """Indexa rutas de archivos de forma simple en memoria.
    No usa modelos ni async. Si una ruta no existe, igual se agrega con size=0.
    Retorna el número de entradas agregadas.
    """
    added = 0
    for p in paths or []:
        try:
            size = os.path.getsize(p) if os.path.exists(p) else 0
        except Exception:
            size = 0
        entry = {
            "filename": os.path.basename(p),
            "path": p,
            "size": size,
        }
        _SIMPLE_INDEX.append(entry)
        added += 1
    return added

def listar_archivos() -> List[dict]:
    """Devuelve el índice simple en memoria."""
    return list(_SIMPLE_INDEX)
