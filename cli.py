"""
Interfaz de Línea de Comandos (CLI) para el Sistema P2P.
Permite interactuar con la red P2P para búsqueda, transferencias y gestión.
"""

import asyncio
import click
import httpx
import json
import os
import sys
from typing import List, Dict, Any, Optional
from datetime import datetime
from pathlib import Path

# Agregar path para imports
sys.path.append(os.path.dirname(__file__))

from shared.models import SearchQuery, FileInfo, PeerInfo
from shared.utils import format_file_size, parse_peer_url

class P2PCLI:
    """
    Cliente CLI para interacción con la red P2P.
    """
    
    def __init__(self, peer_url: str):
        self.peer_url = peer_url.rstrip('/')
        self.client = None
        self.connected = False
        
    async def connect(self):
        """Establece conexión con el peer"""
        try:
            self.client = httpx.AsyncClient(timeout=30.0)
            
            # Verificar conectividad
            response = await self.client.get(f"{self.peer_url}/health")
            if response.status_code == 200:
                self.connected = True
                click.echo(f"✓ Connected to peer: {self.peer_url}")
                return True
            else:
                click.echo(f"✗ Failed to connect to peer: {self.peer_url}")
                return False
                
        except Exception as e:
            click.echo(f"✗ Connection error: {e}")
            return False
    
    async def disconnect(self):
        """Cierra la conexión"""
        if self.client:
            await self.client.aclose()
            self.connected = False
            click.echo("Disconnected from peer")
    
    async def list_peers(self) -> List[Dict]:
        """Lista peers conectados en la red"""
        try:
            response = await self.client.get(f"{self.peer_url}/peers")
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    return result.get("data", [])
            return []
        except Exception as e:
            click.echo(f"Error listing peers: {e}")
            return []
    
    async def search_files(self, query: str, file_type: Optional[str] = None, 
                          limit: int = 50) -> Dict:
        """Busca archivos en la red"""
        try:
            params = {"query": query, "limit": limit}
            if file_type:
                params["file_type"] = file_type
                
            response = await self.client.get(
                f"{self.peer_url}/files/search", 
                params=params
            )
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    return result.get("data", {})
            return {}
        except Exception as e:
            click.echo(f"Error searching files: {e}")
            return {}
    
    async def get_file_info(self, file_id: str) -> Optional[Dict]:
        """Obtiene información de un archivo"""
        try:
            response = await self.client.get(f"{self.peer_url}/files/{file_id}")
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    return result.get("data")
            return None
        except Exception as e:
            click.echo(f"Error getting file info: {e}")
            return None
    
    async def download_file(self, file_id: str, output_path: Optional[str] = None):
        """Descarga un archivo"""
        try:
            # Obtener información del archivo primero
            file_info = await self.get_file_info(file_id)
            if not file_info:
                click.echo(f"File {file_id} not found")
                return False
            
            filename = file_info["filename"]
            if not output_path:
                output_path = filename
            
            # Iniciar descarga streaming
            click.echo(f"Downloading {filename}...")
            
            async with self.client.stream(
                "GET", f"{self.peer_url}/transfer/download/{file_id}"
            ) as response:
                
                if response.status_code == 200:
                    total_size = int(response.headers.get("content-length", 0))
                    downloaded = 0
                    
                    with open(output_path, "wb") as f:
                        async for chunk in response.aiter_bytes(8192):
                            f.write(chunk)
                            downloaded += len(chunk)
                            
                            # Mostrar progreso
                            if total_size > 0:
                                progress = (downloaded / total_size) * 100
                                click.echo(f"\rProgress: {progress:.1f}% "
                                          f"({format_file_size(downloaded)}"
                                          f"/{format_file_size(total_size)})", nl=False)
                    
                    click.echo(f"\n✓ Download completed: {output_path}")
                    return True
                else:
                    click.echo(f"Download failed: {response.status_code}")
                    return False
                    
        except Exception as e:
            click.echo(f"Error downloading file: {e}")
            return False
    
    async def upload_file(self, file_path: str, target_peer_id: str = "local"):
        """Sube un archivo"""
        try:
            if not os.path.exists(file_path):
                click.echo(f"File not found: {file_path}")
                return False
            
            filename = os.path.basename(file_path)
            file_size = os.path.getsize(file_path)
            
            click.echo(f"Uploading {filename} ({format_file_size(file_size)})...")
            
            with open(file_path, "rb") as f:
                files = {"file": (filename, f, "application/octet-stream")}
                data = {"target_peer_id": target_peer_id}
                
                response = await self.client.post(
                    f"{self.peer_url}/transfer/upload",
                    files=files,
                    data=data
                )
            
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    click.echo(f"✓ Upload completed: {filename}")
                    return True
            
            click.echo(f"Upload failed: {response.status_code}")
            return False
            
        except Exception as e:
            click.echo(f"Error uploading file: {e}")
            return False
    
    async def get_transfer_status(self, transfer_id: str) -> Optional[Dict]:
        """Obtiene estado de transferencia"""
        try:
            response = await self.client.get(
                f"{self.peer_url}/transfer/status/{transfer_id}"
            )
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    return result.get("data")
            return None
        except Exception as e:
            click.echo(f"Error getting transfer status: {e}")
            return None
    
    async def list_active_transfers(self) -> List[Dict]:
        """Lista transferencias activas"""
        try:
            response = await self.client.get(f"{self.peer_url}/transfer/active")
            if response.status_code == 200:
                result = response.json()
                if result.get("success"):
                    return result.get("data", [])
            return []
        except Exception as e:
            click.echo(f"Error listing transfers: {e}")
            return []

# Funciones de utilidad para mostrar información

def display_peers(peers: List[Dict]):
    """Muestra lista de peers"""
    if not peers:
        click.echo("No peers found")
        return
    
    click.echo(f"\n📡 Network Peers ({len(peers)} found)")
    click.echo("=" * 80)
    
    for peer in peers:
        status_icon = "🟢" if peer.get("status") == "online" else "🔴"
        click.echo(f"{status_icon} {peer['name']} ({peer['peer_id']})")
        click.echo(f"   Address: {peer['ip']}:{peer['port']}")
        click.echo(f"   Files: {peer.get('files_count', 0)}")
        click.echo(f"   Capabilities: {', '.join(peer.get('capabilities', []))}")
        click.echo()

def display_search_results(results: Dict):
    """Muestra resultados de búsqueda"""
    files = results.get("files", [])
    total = results.get("total_count", 0)
    query_time = results.get("query_time", 0)
    
    if not files:
        click.echo("No files found")
        return
    
    click.echo(f"\n🔍 Search Results ({total} files in {query_time:.3f}s)")
    click.echo("=" * 80)
    
    for file_info in files:
        type_icon = {
            "document": "📄",
            "image": "🖼️",
            "video": "🎥",
            "audio": "🎵",
            "archive": "📦",
            "other": "📁"
        }.get(file_info.get("file_type", "other"), "📁")
        
        click.echo(f"{type_icon} {file_info['filename']}")
        click.echo(f"   ID: {file_info['file_id']}")
        click.echo(f"   Size: {format_file_size(file_info['file_size'])}")
        click.echo(f"   Owner: {file_info['owner_peer_id']}")
        click.echo(f"   Type: {file_info.get('file_type', 'unknown')}")
        
        if file_info.get("download_count", 0) > 0:
            click.echo(f"   Downloads: {file_info['download_count']}")
        
        click.echo()

def display_transfers(transfers: List[Dict]):
    """Muestra transferencias activas"""
    if not transfers:
        click.echo("No active transfers")
        return
    
    click.echo(f"\n📥 Active Transfers ({len(transfers)})")
    click.echo("=" * 80)
    
    for transfer in transfers:
        status_icon = {
            "pending": "⏳",
            "in_progress": "📊",
            "completed": "✅",
            "failed": "❌",
            "cancelled": "⏹️"
        }.get(transfer.get("status"), "❓")
        
        progress = transfer.get("progress", 0) * 100
        speed = transfer.get("speed", 0)
        
        click.echo(f"{status_icon} Transfer {transfer['transfer_id'][:8]}...")
        click.echo(f"   File: {transfer['file_id']}")
        click.echo(f"   Status: {transfer['status']}")
        click.echo(f"   Progress: {progress:.1f}%")
        
        if speed > 0:
            click.echo(f"   Speed: {format_file_size(int(speed))}/s")
        
        click.echo()

# Comando CLI principal

@click.command()
@click.option(
    '--peer-url', '-u',
    default='http://localhost:8001',
    help='URL del peer P2P al que conectarse'
)
@click.option(
    '--interactive', '-i',
    is_flag=True,
    help='Modo interactivo'
)
def main(peer_url: str, interactive: bool):
    """
    Cliente CLI para Sistema P2P de Compartición de Archivos.
    
    Ejemplo:
        python cli.py --peer-url http://localhost:8001 --interactive
    """
    
    async def run_cli():
        cli = P2PCLI(peer_url)
        
        if not await cli.connect():
            return
        
        if interactive:
            await interactive_mode(cli)
        else:
            await cli.disconnect()
    
    try:
        asyncio.run(run_cli())
    except KeyboardInterrupt:
        click.echo("\nGoodbye! 👋")

async def interactive_mode(cli: P2PCLI):
    """Modo interactivo del CLI"""
    click.echo("\n🌐 P2P Network CLI - Interactive Mode")
    click.echo("Type 'help' for available commands or 'quit' to exit")
    
    while True:
        try:
            command = click.prompt("\nP2P", type=str, default="").strip()
            
            if not command:
                continue
                
            parts = command.split()
            cmd = parts[0].lower()
            
            if cmd in ['quit', 'exit', 'q']:
                break
            elif cmd == 'help':
                show_help()
            elif cmd == 'peers':
                peers = await cli.list_peers()
                display_peers(peers)
            elif cmd == 'search':
                if len(parts) < 2:
                    click.echo("Usage: search <query> [file_type] [limit]")
                    continue
                query = parts[1]
                file_type = parts[2] if len(parts) > 2 else None
                limit = int(parts[3]) if len(parts) > 3 else 50
                
                results = await cli.search_files(query, file_type, limit)
                display_search_results(results)
            elif cmd == 'download':
                if len(parts) < 2:
                    click.echo("Usage: download <file_id> [output_path]")
                    continue
                file_id = parts[1]
                output_path = parts[2] if len(parts) > 2 else None
                
                await cli.download_file(file_id, output_path)
            elif cmd == 'upload':
                if len(parts) < 2:
                    click.echo("Usage: upload <file_path> [target_peer_id]")
                    continue
                file_path = parts[1]
                target_peer = parts[2] if len(parts) > 2 else "local"
                
                await cli.upload_file(file_path, target_peer)
            elif cmd == 'transfers':
                transfers = await cli.list_active_transfers()
                display_transfers(transfers)
            elif cmd == 'info':
                if len(parts) < 2:
                    click.echo("Usage: info <file_id>")
                    continue
                file_id = parts[1]
                file_info = await cli.get_file_info(file_id)
                
                if file_info:
                    click.echo(f"\n📄 File Information")
                    click.echo("=" * 40)
                    for key, value in file_info.items():
                        if key == 'file_size':
                            value = format_file_size(value)
                        click.echo(f"{key.title()}: {value}")
                else:
                    click.echo("File not found")
            elif cmd == 'status':
                if len(parts) < 2:
                    click.echo("Usage: status <transfer_id>")
                    continue
                transfer_id = parts[1]
                status = await cli.get_transfer_status(transfer_id)
                
                if status:
                    click.echo(f"\n📊 Transfer Status")
                    click.echo("=" * 40)
                    for key, value in status.items():
                        if key == 'progress':
                            value = f"{value * 100:.1f}%"
                        elif 'bytes' in key or 'size' in key:
                            value = format_file_size(value)
                        click.echo(f"{key.title()}: {value}")
                else:
                    click.echo("Transfer not found")
            else:
                click.echo(f"Unknown command: {cmd}. Type 'help' for available commands.")
                
        except KeyboardInterrupt:
            break
        except Exception as e:
            click.echo(f"Error: {e}")
    
    await cli.disconnect()

def show_help():
    """Muestra ayuda de comandos"""
    help_text = """
📚 Available Commands:

Network Commands:
  peers                          - List connected peers
  
File Commands:
  search <query> [type] [limit]  - Search files in network
  info <file_id>                 - Get detailed file information
  
Transfer Commands:
  download <file_id> [path]      - Download file from network
  upload <file_path> [peer_id]   - Upload file to network
  transfers                      - List active transfers
  status <transfer_id>           - Get transfer status
  
General Commands:
  help                          - Show this help
  quit, exit, q                 - Exit CLI

Examples:
  search "document" document 10
  download abc123 ./downloads/file.pdf
  upload ./myfile.txt peer_002
"""
    click.echo(help_text)

if __name__ == "__main__":
    main()
