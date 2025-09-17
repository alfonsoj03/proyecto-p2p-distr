"""
Utilidades compartidas para el sistema P2P.
Funciones helper y utilidades comunes.
"""

import hashlib
import os
import uuid
import asyncio
import logging
import mimetypes
from typing import Optional, List, Dict, Any
from pathlib import Path
from datetime import datetime
import yaml
import json

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('p2p_system.log'),
        logging.StreamHandler()
    ]
)

def generate_id() -> str:
    """Genera un ID único"""
    return str(uuid.uuid4())

def generate_peer_id(name: str) -> str:
    """Genera un peer ID basado en el nombre"""
    return f"peer_{hashlib.md5(name.encode()).hexdigest()[:8]}"

def calculate_file_hash(file_path: str, algorithm: str = "md5") -> Optional[str]:
    """
    Calcula el hash de un archivo.
    
    Args:
        file_path: Ruta del archivo
        algorithm: Algoritmo de hash (md5, sha1, sha256)
    
    Returns:
        Hash del archivo o None si hay error
    """
    try:
        hash_algo = hashlib.new(algorithm)
        with open(file_path, 'rb') as f:
            for chunk in iter(lambda: f.read(8192), b""):
                hash_algo.update(chunk)
        return hash_algo.hexdigest()
    except Exception as e:
        logging.error(f"Error calculating hash for {file_path}: {e}")
        return None

def get_file_info(file_path: str) -> Optional[Dict[str, Any]]:
    """
    Obtiene información detallada de un archivo.
    
    Args:
        file_path: Ruta del archivo
    
    Returns:
        Diccionario con información del archivo
    """
    try:
        path = Path(file_path)
        if not path.exists():
            return None
            
        stat = path.stat()
        mime_type, _ = mimetypes.guess_type(file_path)
        
        return {
            'filename': path.name,
            'file_path': str(path.absolute()),
            'file_size': stat.st_size,
            'mime_type': mime_type or 'application/octet-stream',
            'created_at': datetime.fromtimestamp(stat.st_ctime),
            'modified_at': datetime.fromtimestamp(stat.st_mtime),
            'checksum': calculate_file_hash(file_path)
        }
    except Exception as e:
        logging.error(f"Error getting file info for {file_path}: {e}")
        return None

def determine_file_type(file_path: str) -> str:
    """
    Determina el tipo de archivo basado en su extensión.
    
    Args:
        file_path: Ruta del archivo
    
    Returns:
        Tipo de archivo categorizado
    """
    extension = Path(file_path).suffix.lower()
    
    type_mapping = {
        # Documentos
        '.txt': 'document', '.doc': 'document', '.docx': 'document',
        '.pdf': 'document', '.rtf': 'document', '.odt': 'document',
        '.xls': 'document', '.xlsx': 'document', '.ppt': 'document',
        '.pptx': 'document',
        
        # Imágenes
        '.jpg': 'image', '.jpeg': 'image', '.png': 'image',
        '.gif': 'image', '.bmp': 'image', '.svg': 'image',
        '.tiff': 'image', '.webp': 'image',
        
        # Videos
        '.mp4': 'video', '.avi': 'video', '.mkv': 'video',
        '.mov': 'video', '.wmv': 'video', '.flv': 'video',
        '.webm': 'video', '.m4v': 'video',
        
        # Audio
        '.mp3': 'audio', '.wav': 'audio', '.flac': 'audio',
        '.aac': 'audio', '.ogg': 'audio', '.wma': 'audio',
        '.m4a': 'audio',
        
        # Archivos
        '.zip': 'archive', '.rar': 'archive', '.7z': 'archive',
        '.tar': 'archive', '.gz': 'archive', '.bz2': 'archive',
        '.xz': 'archive'
    }
    
    return type_mapping.get(extension, 'other')

def scan_directory(directory: str, recursive: bool = True) -> List[Dict[str, Any]]:
    """
    Escanea un directorio y retorna información de todos los archivos.
    
    Args:
        directory: Directorio a escanear
        recursive: Si incluir subdirectorios
    
    Returns:
        Lista de información de archivos
    """
    files_info = []
    try:
        path = Path(directory)
        if not path.exists():
            logging.warning(f"Directory does not exist: {directory}")
            return files_info
            
        pattern = "**/*" if recursive else "*"
        for file_path in path.glob(pattern):
            if file_path.is_file():
                info = get_file_info(str(file_path))
                if info:
                    info['file_type'] = determine_file_type(str(file_path))
                    files_info.append(info)
                    
    except Exception as e:
        logging.error(f"Error scanning directory {directory}: {e}")
        
    return files_info

def load_yaml_config(config_path: str) -> Optional[Dict[str, Any]]:
    """
    Carga configuración desde archivo YAML.
    
    Args:
        config_path: Ruta del archivo de configuración
    
    Returns:
        Diccionario de configuración o None si hay error
    """
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f)
    except Exception as e:
        logging.error(f"Error loading config from {config_path}: {e}")
        return None

def save_yaml_config(config: Dict[str, Any], config_path: str) -> bool:
    """
    Guarda configuración en archivo YAML.
    
    Args:
        config: Diccionario de configuración
        config_path: Ruta del archivo de configuración
    
    Returns:
        True si se guardó correctamente
    """
    try:
        os.makedirs(os.path.dirname(config_path), exist_ok=True)
        with open(config_path, 'w', encoding='utf-8') as f:
            yaml.dump(config, f, default_flow_style=False, allow_unicode=True)
        return True
    except Exception as e:
        logging.error(f"Error saving config to {config_path}: {e}")
        return False

def format_file_size(size_bytes: int) -> str:
    """
    Formatea el tamaño de archivo en formato legible.
    
    Args:
        size_bytes: Tamaño en bytes
    
    Returns:
        Tamaño formateado (ej: "1.5 MB")
    """
    if size_bytes == 0:
        return "0 B"
        
    size_names = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while size_bytes >= 1024 and i < len(size_names) - 1:
        size_bytes /= 1024.0
        i += 1
        
    return f"{size_bytes:.1f} {size_names[i]}"

def validate_ip_port(ip: str, port: int) -> bool:
    """
    Valida formato de IP y puerto.
    
    Args:
        ip: Dirección IP
        port: Puerto
    
    Returns:
        True si son válidos
    """
    try:
        # Validación básica de IP
        parts = ip.split('.')
        if len(parts) != 4 or ip == "0.0.0.0":
            return ip in ["localhost", "127.0.0.1", "0.0.0.0"]
        
        for part in parts:
            if not 0 <= int(part) <= 255:
                return False
                
        # Validación de puerto
        return 1 <= port <= 65535
        
    except Exception:
        return False

def create_directory_structure(base_path: str, peer_id: str) -> str:
    """
    Crea estructura de directorios para un peer.
    
    Args:
        base_path: Directorio base
        peer_id: ID del peer
    
    Returns:
        Ruta del directorio del peer
    """
    peer_dir = os.path.join(base_path, peer_id)
    os.makedirs(peer_dir, exist_ok=True)
    
    # Crear subdirectorios
    subdirs = ['shared', 'downloads', 'temp', 'logs']
    for subdir in subdirs:
        os.makedirs(os.path.join(peer_dir, subdir), exist_ok=True)
        
    return peer_dir

async def check_port_available(port: int, host: str = "localhost") -> bool:
    """
    Verifica si un puerto está disponible.
    
    Args:
        port: Puerto a verificar
        host: Host a verificar
    
    Returns:
        True si el puerto está disponible
    """
    try:
        server = await asyncio.start_server(
            lambda r, w: None, host, port
        )
        server.close()
        await server.wait_closed()
        return True
    except Exception:
        return False

def parse_peer_url(url: str) -> Optional[Dict[str, Any]]:
    """
    Parsea URL de peer y extrae componentes.
    
    Args:
        url: URL del peer (ej: http://localhost:8001)
    
    Returns:
        Diccionario con componentes de la URL
    """
    try:
        from urllib.parse import urlparse
        parsed = urlparse(url)
        return {
            'scheme': parsed.scheme,
            'hostname': parsed.hostname,
            'port': parsed.port,
            'path': parsed.path
        }
    except Exception as e:
        logging.error(f"Error parsing peer URL {url}: {e}")
        return None

class AsyncTimer:
    """Utilidad para medir tiempo de operaciones asíncronas"""
    
    def __init__(self):
        self.start_time = None
        self.end_time = None
    
    async def __aenter__(self):
        self.start_time = asyncio.get_event_loop().time()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self.end_time = asyncio.get_event_loop().time()
    
    @property
    def elapsed(self) -> float:
        """Tiempo transcurrido en segundos"""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return 0.0
