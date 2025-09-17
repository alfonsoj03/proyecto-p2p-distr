"""
Orquestador Principal del Sistema P2P.
Gestiona el bootstrap y ejecución de todos los microservicios de un peer.
"""

import asyncio
import logging
import signal
import sys
import os
from pathlib import Path
import click
import uvicorn
from typing import Optional, Dict, Any
import yaml
from datetime import datetime

# Agregar path para imports
sys.path.append(os.path.dirname(__file__))

# Imports de servicios
from shared.models import PeerConfig
from shared.utils import load_yaml_config, create_directory_structure
from services.directory.service import init_directory_service, get_directory_service
from services.directory.api import app as directory_app
from services.directory.grpc_service import get_grpc_server
from services.file.service import init_file_service, get_file_service
from services.transfer.service import init_transfer_service, get_transfer_service
from client.p2p_client import init_p2p_client, get_p2p_client

# Configurar logging básico
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class P2PPeerOrchestrator:
    """
    Orquestador principal para un peer P2P.
    Maneja el ciclo de vida completo de todos los microservicios.
    """
    
    def __init__(self, config_path: str):
        self.config_path = config_path
        self.config: Optional[PeerConfig] = None
        self.services: Dict[str, Any] = {}
        self.running = False
        self.shutdown_event = asyncio.Event()
        
        # Tasks de servicios
        self.service_tasks = []
        
    async def bootstrap(self):
        """
        Proceso de Bootstrap del peer.
        Carga configuración e inicializa servicios.
        """
        try:
            logger.info(f"Starting peer bootstrap from config: {self.config_path}")
            
            # 1. Cargar configuración
            await self._load_configuration()
            
            # 2. Configurar logging
            await self._setup_logging()
            
            # 3. Crear estructura de directorios
            await self._setup_directories()
            
            # 4. Inicializar servicios
            await self._initialize_services()
            
            # 5. Configurar manejo de señales
            self._setup_signal_handlers()
            
            logger.info(f"Peer {self.config.peer_id} bootstrap completed successfully")
            
        except Exception as e:
            logger.error(f"Bootstrap failed: {e}")
            raise
    
    async def start_peer(self):
        """Inicia todos los servicios del peer"""
        try:
            logger.info(f"Starting peer {self.config.peer_id}...")
            self.running = True
            
            # Iniciar servicios habilitados
            start_tasks = []
            
            # Directory Service (si está habilitado)
            if self.config.services.get('directory', {}).get('enabled', False):
                start_tasks.append(self._start_directory_service())
            
            # File Service
            if self.config.services.get('file', {}).get('enabled', True):
                start_tasks.append(self._start_file_service())
            
            # Transfer Service
            if self.config.services.get('transfer', {}).get('enabled', True):
                start_tasks.append(self._start_transfer_service())
            
            # P2P Client
            start_tasks.append(self._start_p2p_client())
            
            # Iniciar servicios en paralelo
            if start_tasks:
                await asyncio.gather(*start_tasks)
            
            # Iniciar tareas de mantenimiento
            maintenance_task = asyncio.create_task(self._maintenance_loop())
            self.service_tasks.append(maintenance_task)
            
            logger.info(f"Peer {self.config.peer_id} started successfully")
            
            # Esperar señal de shutdown
            await self.shutdown_event.wait()
            
        except Exception as e:
            logger.error(f"Error starting peer: {e}")
            raise
        finally:
            await self.stop_peer()
    
    async def stop_peer(self):
        """Detiene todos los servicios del peer"""
        try:
            if not self.running:
                return
                
            logger.info(f"Stopping peer {self.config.peer_id}...")
            self.running = False
            
            # Cancelar tareas de servicios
            for task in self.service_tasks:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            
            # Detener servicios
            stop_tasks = []
            
            if 'p2p_client' in self.services:
                stop_tasks.append(self.services['p2p_client'].stop_client())
            
            if 'transfer_service' in self.services:
                stop_tasks.append(self.services['transfer_service'].stop_service())
            
            if 'file_service' in self.services:
                stop_tasks.append(self.services['file_service'].stop_service())
            
            if 'directory_service' in self.services:
                stop_tasks.append(self.services['directory_service'].stop_service())
            
            if 'grpc_server' in self.services:
                stop_tasks.append(self.services['grpc_server'].stop_server())
            
            # Ejecutar detenciones en paralelo
            if stop_tasks:
                await asyncio.gather(*stop_tasks, return_exceptions=True)
            
            logger.info(f"Peer {self.config.peer_id} stopped successfully")
            
        except Exception as e:
            logger.error(f"Error stopping peer: {e}")
    
    async def _load_configuration(self):
        """Carga la configuración desde archivo YAML"""
        try:
            if not os.path.exists(self.config_path):
                raise FileNotFoundError(f"Config file not found: {self.config_path}")
            
            config_dict = load_yaml_config(self.config_path)
            if not config_dict:
                raise ValueError("Failed to load configuration")
            
            # Convertir a objeto PeerConfig
            self.config = PeerConfig(**config_dict)
            
            logger.info(f"Configuration loaded for peer: {self.config.peer_id}")
            
        except Exception as e:
            logger.error(f"Error loading configuration: {e}")
            raise
    
    async def _setup_logging(self):
        """Configura el sistema de logging"""
        try:
            # Crear directorio de logs
            log_file = self.config.log_file
            if log_file:
                log_dir = os.path.dirname(log_file)
                os.makedirs(log_dir, exist_ok=True)
                
                # Configurar handler para archivo
                file_handler = logging.FileHandler(log_file)
                file_handler.setLevel(getattr(logging, self.config.log_level))
                
                formatter = logging.Formatter(
                    '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
                )
                file_handler.setFormatter(formatter)
                
                # Agregar handler al root logger
                root_logger = logging.getLogger()
                root_logger.addHandler(file_handler)
                root_logger.setLevel(getattr(logging, self.config.log_level))
            
        except Exception as e:
            logger.warning(f"Error setting up logging: {e}")
    
    async def _setup_directories(self):
        """Crea estructura de directorios necesarios"""
        try:
            # Crear directorio base del peer
            base_dir = create_directory_structure("./files", self.config.peer_id)
            
            # Actualizar configuración con directorio creado
            if not os.path.isabs(self.config.files_directory):
                self.config.files_directory = os.path.join(base_dir, "shared")
            
            # Crear directorios adicionales
            os.makedirs(self.config.files_directory, exist_ok=True)
            os.makedirs("./logs", exist_ok=True)
            
            logger.info(f"Directory structure created: {base_dir}")
            
        except Exception as e:
            logger.error(f"Error setting up directories: {e}")
            raise
    
    async def _initialize_services(self):
        """Inicializa instancias de servicios"""
        try:
            # Directory Service (si está habilitado)
            if self.config.services.get('directory', {}).get('enabled', False):
                directory_service = init_directory_service(self.config)
                self.services['directory_service'] = directory_service
                
                # gRPC Server para Directory Service
                grpc_server = get_grpc_server(self.config.grpc_port)
                self.services['grpc_server'] = grpc_server
            
            # File Service
            if self.config.services.get('file', {}).get('enabled', True):
                file_service = init_file_service(self.config)
                self.services['file_service'] = file_service
            
            # Transfer Service
            if self.config.services.get('transfer', {}).get('enabled', True):
                transfer_service = init_transfer_service(self.config)
                self.services['transfer_service'] = transfer_service
            
            # P2P Client
            p2p_client = init_p2p_client(self.config)
            self.services['p2p_client'] = p2p_client
            
            logger.info("Services initialized successfully")
            
        except Exception as e:
            logger.error(f"Error initializing services: {e}")
            raise
    
    async def _start_directory_service(self):
        """Inicia el Directory Service"""
        try:
            directory_service = self.services['directory_service']
            await directory_service.start_service()
            
            # Iniciar gRPC server en background
            if 'grpc_server' in self.services:
                grpc_task = asyncio.create_task(
                    self.services['grpc_server'].start_server(directory_service)
                )
                self.service_tasks.append(grpc_task)
            
            # Iniciar FastAPI server en background
            config = uvicorn.Config(
                directory_app,
                host=self.config.ip,
                port=self.config.rest_port,
                log_level=self.config.log_level.lower()
            )
            server = uvicorn.Server(config)
            api_task = asyncio.create_task(server.serve())
            self.service_tasks.append(api_task)
            
        except Exception as e:
            logger.error(f"Error starting directory service: {e}")
            raise
    
    async def _start_file_service(self):
        """Inicia el File Service"""
        try:
            file_service = self.services['file_service']
            await file_service.start_service()
            
        except Exception as e:
            logger.error(f"Error starting file service: {e}")
            raise
    
    async def _start_transfer_service(self):
        """Inicia el Transfer Service"""
        try:
            transfer_service = self.services['transfer_service']
            await transfer_service.start_service()
            
        except Exception as e:
            logger.error(f"Error starting transfer service: {e}")
            raise
    
    async def _start_p2p_client(self):
        """Inicia el P2P Client"""
        try:
            p2p_client = self.services['p2p_client']
            await p2p_client.start_client()
            
        except Exception as e:
            logger.error(f"Error starting P2P client: {e}")
            raise
    
    async def _maintenance_loop(self):
        """Loop de mantenimiento periódico"""
        try:
            while self.running:
                await asyncio.sleep(30)  # Cada 30 segundos
                
                # Actualizar estado de peers
                if 'p2p_client' in self.services:
                    await self.services['p2p_client'].update_peer_status()
                
                # Otras tareas de mantenimiento...
                
        except asyncio.CancelledError:
            logger.info("Maintenance loop cancelled")
        except Exception as e:
            logger.error(f"Error in maintenance loop: {e}")
    
    def _setup_signal_handlers(self):
        """Configura manejadores de señales para shutdown graceful"""
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, initiating shutdown...")
            asyncio.create_task(self._trigger_shutdown())
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
    
    async def _trigger_shutdown(self):
        """Activa el proceso de shutdown"""
        self.shutdown_event.set()

# CLI usando Click
@click.command()
@click.option(
    '--config', '-c',
    required=True,
    type=click.Path(exists=True),
    help='Path to peer configuration YAML file'
)
@click.option(
    '--daemon', '-d',
    is_flag=True,
    help='Run as daemon process'
)
def main(config: str, daemon: bool):
    """
    Inicia un peer P2P con la configuración especificada.
    
    Ejemplo:
        python main.py --config config/peer1.yaml
    """
    try:
        # Crear orquestador
        orchestrator = P2PPeerOrchestrator(config)
        
        async def run_peer():
            try:
                await orchestrator.bootstrap()
                await orchestrator.start_peer()
            except KeyboardInterrupt:
                logger.info("Received keyboard interrupt")
            except Exception as e:
                logger.error(f"Peer execution failed: {e}")
                sys.exit(1)
        
        # Ejecutar peer
        if daemon:
            logger.info("Starting peer in daemon mode...")
            # TODO: Implementar modo daemon
            
        asyncio.run(run_peer())
        
    except Exception as e:
        logger.error(f"Failed to start peer: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
