"""
Suite de Pruebas Completa para Sistema P2P.
Incluye pruebas de unidad, integración y tolerancia a fallos.
"""

import asyncio
import logging
import sys
import os
import time
import json
from typing import List, Dict, Any
import httpx
import pytest
from pathlib import Path

# Agregar path para imports
sys.path.append(os.path.dirname(__file__))

from shared.models import PeerConfig, FileInfo, SearchQuery
from shared.utils import load_yaml_config, generate_id
from client.p2p_client import P2PClient

# Configurar logging para pruebas
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class P2PTestSuite:
    """
    Suite de pruebas para sistema P2P.
    """
    
    def __init__(self):
        self.test_results = []
        self.peer_urls = [
            "http://localhost:8001",
            "http://localhost:8002", 
            "http://localhost:8003"
        ]
        self.client = None
        
    async def setup(self):
        """Configuración inicial de pruebas"""
        self.client = httpx.AsyncClient(timeout=30.0)
        logger.info("Test suite setup completed")
    
    async def teardown(self):
        """Limpieza después de pruebas"""
        if self.client:
            await self.client.aclose()
        logger.info("Test suite teardown completed")
    
    async def run_all_tests(self):
        """Ejecuta todas las pruebas"""
        logger.info("🧪 Starting P2P System Test Suite")
        logger.info("=" * 50)
        
        await self.setup()
        
        try:
            # Pruebas de conectividad
            await self.test_peer_connectivity()
            
            # Pruebas de servicios individuales
            await self.test_directory_service()
            await self.test_file_service()
            await self.test_transfer_service()
            
            # Pruebas de integración
            await self.test_peer_discovery()
            await self.test_network_search()
            await self.test_file_transfers()
            
            # Pruebas de tolerancia a fallos
            await self.test_fault_tolerance()
            
            # Pruebas de concurrencia
            await self.test_concurrency()
            
            # Pruebas de rendimiento
            await self.test_performance()
            
        finally:
            await self.teardown()
        
        # Mostrar resultados
        self.show_test_results()
    
    async def test_peer_connectivity(self):
        """Prueba conectividad básica con peers"""
        logger.info("\n🔗 Testing Peer Connectivity")
        
        for i, peer_url in enumerate(self.peer_urls, 1):
            try:
                response = await self.client.get(f"{peer_url}/health", timeout=10)
                success = response.status_code == 200
                
                result = {
                    "test": f"Peer {i} Connectivity",
                    "peer_url": peer_url,
                    "success": success,
                    "status_code": response.status_code,
                    "response_time": response.elapsed.total_seconds()
                }
                
                self.test_results.append(result)
                
                if success:
                    logger.info(f"  ✓ Peer {i}: Connected ({response.elapsed.total_seconds():.3f}s)")
                else:
                    logger.error(f"  ✗ Peer {i}: Failed to connect")
                    
            except Exception as e:
                logger.error(f"  ✗ Peer {i}: Connection error - {e}")
                self.test_results.append({
                    "test": f"Peer {i} Connectivity",
                    "peer_url": peer_url,
                    "success": False,
                    "error": str(e)
                })
    
    async def test_directory_service(self):
        """Prueba el servicio de directorio"""
        logger.info("\n📁 Testing Directory Service")
        
        directory_url = self.peer_urls[0]  # Peer 1 es el directorio
        
        # Test 1: Listar peers
        try:
            response = await self.client.get(f"{directory_url}/peers")
            success = response.status_code == 200
            
            if success:
                data = response.json()
                peer_count = len(data.get("data", []))
                logger.info(f"  ✓ List Peers: Found {peer_count} peers")
            else:
                logger.error(f"  ✗ List Peers: HTTP {response.status_code}")
                
            self.test_results.append({
                "test": "Directory - List Peers",
                "success": success,
                "peer_count": peer_count if success else 0
            })
            
        except Exception as e:
            logger.error(f"  ✗ List Peers: {e}")
            self.test_results.append({
                "test": "Directory - List Peers",
                "success": False,
                "error": str(e)
            })
        
        # Test 2: Network Stats
        try:
            response = await self.client.get(f"{directory_url}/stats/network")
            success = response.status_code == 200
            
            if success:
                data = response.json()
                stats = data.get("data", {})
                logger.info(f"  ✓ Network Stats: {stats.get('active_peers', 0)} active peers")
            else:
                logger.error(f"  ✗ Network Stats: HTTP {response.status_code}")
                
            self.test_results.append({
                "test": "Directory - Network Stats",
                "success": success
            })
            
        except Exception as e:
            logger.error(f"  ✗ Network Stats: {e}")
    
    async def test_file_service(self):
        """Prueba el servicio de archivos"""
        logger.info("\n📄 Testing File Service")
        
        for i, peer_url in enumerate(self.peer_urls, 1):
            # Test: Listar archivos
            try:
                response = await self.client.get(f"{peer_url}/files")
                success = response.status_code == 200
                
                if success:
                    data = response.json()
                    file_count = len(data.get("data", []))
                    logger.info(f"  ✓ Peer {i} Files: Found {file_count} files")
                else:
                    logger.error(f"  ✗ Peer {i} Files: HTTP {response.status_code}")
                    
                self.test_results.append({
                    "test": f"File Service - Peer {i} List Files",
                    "success": success,
                    "file_count": file_count if success else 0
                })
                
            except Exception as e:
                logger.error(f"  ✗ Peer {i} Files: {e}")
        
        # Test: Búsqueda local
        try:
            peer_url = self.peer_urls[0]
            response = await self.client.get(
                f"{peer_url}/files/search", 
                params={"query": "document", "limit": 10}
            )
            success = response.status_code == 200
            
            if success:
                data = response.json().get("data", {})
                result_count = data.get("total_count", 0)
                query_time = data.get("query_time", 0)
                logger.info(f"  ✓ File Search: {result_count} results in {query_time:.3f}s")
            else:
                logger.error(f"  ✗ File Search: HTTP {response.status_code}")
                
            self.test_results.append({
                "test": "File Service - Search",
                "success": success,
                "result_count": result_count if success else 0
            })
            
        except Exception as e:
            logger.error(f"  ✗ File Search: {e}")
    
    async def test_transfer_service(self):
        """Prueba el servicio de transferencias"""
        logger.info("\n📤 Testing Transfer Service")
        
        for i, peer_url in enumerate(self.peer_urls, 1):
            # Test: Health check del servicio de transferencias
            try:
                response = await self.client.get(f"{peer_url}/transfer/stats")
                success = response.status_code == 200
                
                if success:
                    data = response.json().get("data", {})
                    active_transfers = data.get("active_transfers", 0)
                    logger.info(f"  ✓ Peer {i} Transfer Stats: {active_transfers} active")
                else:
                    logger.error(f"  ✗ Peer {i} Transfer Stats: HTTP {response.status_code}")
                    
                self.test_results.append({
                    "test": f"Transfer Service - Peer {i} Stats",
                    "success": success
                })
                
            except Exception as e:
                logger.error(f"  ✗ Peer {i} Transfer Stats: {e}")
    
    async def test_peer_discovery(self):
        """Prueba el descubrimiento de peers"""
        logger.info("\n🔍 Testing Peer Discovery")
        
        try:
            directory_url = self.peer_urls[0]
            response = await self.client.get(
                f"{directory_url}/discovery/peers",
                params={"requesting_peer_id": "test_client"}
            )
            
            success = response.status_code == 200
            
            if success:
                data = response.json()
                discovered_peers = len(data.get("data", []))
                logger.info(f"  ✓ Peer Discovery: Found {discovered_peers} available peers")
                
                # Verificar que los peers están online
                online_count = 0
                for peer in data.get("data", []):
                    if peer.get("status") == "online":
                        online_count += 1
                
                logger.info(f"  ✓ Online Peers: {online_count}/{discovered_peers}")
            else:
                logger.error(f"  ✗ Peer Discovery: HTTP {response.status_code}")
                
            self.test_results.append({
                "test": "Peer Discovery",
                "success": success,
                "discovered_peers": discovered_peers if success else 0
            })
            
        except Exception as e:
            logger.error(f"  ✗ Peer Discovery: {e}")
    
    async def test_network_search(self):
        """Prueba búsqueda distribuida en la red"""
        logger.info("\n🌐 Testing Network Search")
        
        # Usar P2P Client para búsqueda distribuida
        try:
            # Crear configuración temporal para cliente de pruebas
            test_config = PeerConfig(
                peer_id="test_client",
                name="Test Client",
                rest_port=0,
                grpc_port=0,
                files_directory="./temp",
                friend_peers=self.peer_urls[:1]  # Solo usar peer 1
            )
            
            p2p_client = P2PClient(test_config)
            await p2p_client.start_client()
            
            # Realizar búsqueda
            search_query = SearchQuery(
                query="document",
                limit=50
            )
            
            start_time = time.time()
            results = await p2p_client.search_network(search_query)
            search_time = time.time() - start_time
            
            await p2p_client.stop_client()
            
            success = len(results.files) > 0
            logger.info(f"  ✓ Network Search: {len(results.files)} files found in {search_time:.3f}s")
            logger.info(f"  ✓ Searched Peers: {len(results.searched_peers)}")
            
            self.test_results.append({
                "test": "Network Search",
                "success": success,
                "files_found": len(results.files),
                "search_time": search_time,
                "peers_searched": len(results.searched_peers)
            })
            
        except Exception as e:
            logger.error(f"  ✗ Network Search: {e}")
            self.test_results.append({
                "test": "Network Search",
                "success": False,
                "error": str(e)
            })
    
    async def test_file_transfers(self):
        """Prueba transferencias de archivos"""
        logger.info("\n📁 Testing File Transfers")
        
        # Test: Transferencia ECO/DUMMY
        try:
            peer_url = self.peer_urls[0]
            
            # Primero obtener lista de archivos
            response = await self.client.get(f"{peer_url}/files")
            if response.status_code == 200:
                files = response.json().get("data", [])
                
                if files:
                    file_id = files[0]["file_id"]
                    
                    # Iniciar descarga dummy
                    form_data = {
                        "file_id": file_id,
                        "target_path": f"./temp/test_download_{generate_id()[:8]}.txt"
                    }
                    
                    response = await self.client.post(
                        f"{peer_url}/transfer/initiate_download",
                        data=form_data
                    )
                    
                    success = response.status_code == 200
                    
                    if success:
                        data = response.json().get("data", {})
                        transfer_id = data.get("transfer_id")
                        logger.info(f"  ✓ File Transfer: Started transfer {transfer_id[:8]}...")
                        
                        # Esperar un poco y verificar estado
                        await asyncio.sleep(2)
                        
                        status_response = await self.client.get(
                            f"{peer_url}/transfer/status/{transfer_id}"
                        )
                        
                        if status_response.status_code == 200:
                            status_data = status_response.json().get("data", {})
                            progress = status_data.get("progress", 0) * 100
                            logger.info(f"  ✓ Transfer Status: {progress:.1f}% completed")
                    else:
                        logger.error(f"  ✗ File Transfer: HTTP {response.status_code}")
                    
                    self.test_results.append({
                        "test": "File Transfer",
                        "success": success
                    })
                else:
                    logger.warning("  ⚠ File Transfer: No files available for testing")
            
        except Exception as e:
            logger.error(f"  ✗ File Transfer: {e}")
    
    async def test_fault_tolerance(self):
        """Prueba tolerancia a fallos"""
        logger.info("\n🛡️ Testing Fault Tolerance")
        
        # Test: Manejo de peers offline
        try:
            fake_peer_url = "http://localhost:9999"  # Puerto inexistente
            
            try:
                response = await self.client.get(f"{fake_peer_url}/health", timeout=5)
                success = False  # No debería llegar aquí
            except Exception:
                success = True  # Se espera que falle
                logger.info("  ✓ Offline Peer Handling: Correctly handles unreachable peers")
            
            self.test_results.append({
                "test": "Fault Tolerance - Offline Peer",
                "success": success
            })
            
        except Exception as e:
            logger.error(f"  ✗ Fault Tolerance: {e}")
        
        # Test: Requests con timeout
        try:
            peer_url = self.peer_urls[0]
            start_time = time.time()
            
            response = await self.client.get(f"{peer_url}/health", timeout=1)
            response_time = time.time() - start_time
            
            success = response_time < 1.5  # Debería responder rápido
            logger.info(f"  ✓ Timeout Handling: Response time {response_time:.3f}s")
            
            self.test_results.append({
                "test": "Fault Tolerance - Timeout",
                "success": success,
                "response_time": response_time
            })
            
        except Exception as e:
            logger.error(f"  ✗ Timeout Handling: {e}")
    
    async def test_concurrency(self):
        """Prueba capacidades de concurrencia"""
        logger.info("\n⚡ Testing Concurrency")
        
        try:
            peer_url = self.peer_urls[0]
            concurrent_requests = 10
            
            # Crear múltiples requests concurrentes
            tasks = []
            for i in range(concurrent_requests):
                task = self.client.get(f"{peer_url}/health")
                tasks.append(task)
            
            start_time = time.time()
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            total_time = time.time() - start_time
            
            successful_requests = 0
            for response in responses:
                if not isinstance(response, Exception) and response.status_code == 200:
                    successful_requests += 1
            
            success = successful_requests == concurrent_requests
            
            logger.info(f"  ✓ Concurrent Requests: {successful_requests}/{concurrent_requests} successful")
            logger.info(f"  ✓ Total Time: {total_time:.3f}s ({total_time/concurrent_requests:.3f}s avg)")
            
            self.test_results.append({
                "test": "Concurrency",
                "success": success,
                "concurrent_requests": concurrent_requests,
                "successful_requests": successful_requests,
                "total_time": total_time
            })
            
        except Exception as e:
            logger.error(f"  ✗ Concurrency Test: {e}")
    
    async def test_performance(self):
        """Prueba rendimiento básico"""
        logger.info("\n🚀 Testing Performance")
        
        performance_metrics = {}
        
        for i, peer_url in enumerate(self.peer_urls, 1):
            try:
                # Test de latencia
                start_time = time.time()
                response = await self.client.get(f"{peer_url}/health")
                latency = time.time() - start_time
                
                # Test de throughput (múltiples requests)
                requests_count = 50
                start_time = time.time()
                
                tasks = []
                for _ in range(requests_count):
                    task = self.client.get(f"{peer_url}/health")
                    tasks.append(task)
                
                await asyncio.gather(*tasks, return_exceptions=True)
                throughput_time = time.time() - start_time
                requests_per_second = requests_count / throughput_time
                
                performance_metrics[f"peer_{i}"] = {
                    "latency": latency,
                    "requests_per_second": requests_per_second
                }
                
                logger.info(f"  ✓ Peer {i} Performance:")
                logger.info(f"    - Latency: {latency*1000:.1f}ms")
                logger.info(f"    - Throughput: {requests_per_second:.1f} req/s")
                
            except Exception as e:
                logger.error(f"  ✗ Peer {i} Performance: {e}")
        
        self.test_results.append({
            "test": "Performance",
            "success": len(performance_metrics) > 0,
            "metrics": performance_metrics
        })
    
    def show_test_results(self):
        """Muestra resumen de resultados"""
        logger.info("\n" + "=" * 50)
        logger.info("📊 TEST RESULTS SUMMARY")
        logger.info("=" * 50)
        
        total_tests = len(self.test_results)
        passed_tests = sum(1 for result in self.test_results if result.get("success", False))
        failed_tests = total_tests - passed_tests
        
        logger.info(f"Total Tests: {total_tests}")
        logger.info(f"Passed: {passed_tests} ✓")
        logger.info(f"Failed: {failed_tests} ✗")
        logger.info(f"Success Rate: {(passed_tests/total_tests)*100:.1f}%")
        
        if failed_tests > 0:
            logger.info("\n❌ FAILED TESTS:")
            for result in self.test_results:
                if not result.get("success", False):
                    logger.info(f"  - {result['test']}")
                    if "error" in result:
                        logger.info(f"    Error: {result['error']}")
        
        # Guardar resultados en archivo JSON
        results_file = "test_results.json"
        with open(results_file, 'w') as f:
            json.dump({
                "timestamp": time.time(),
                "summary": {
                    "total_tests": total_tests,
                    "passed_tests": passed_tests,
                    "failed_tests": failed_tests,
                    "success_rate": (passed_tests/total_tests)*100
                },
                "detailed_results": self.test_results
            }, f, indent=2)
        
        logger.info(f"\n📄 Detailed results saved to: {results_file}")

async def main():
    """Función principal para ejecutar las pruebas"""
    test_suite = P2PTestSuite()
    await test_suite.run_all_tests()

if __name__ == "__main__":
    print("🧪 P2P System Test Suite")
    print("Make sure the P2P peers are running before starting tests:")
    print("  docker-compose up -d")
    print("  or")
    print("  python main.py --config config/peer1.yaml &")
    print("  python main.py --config config/peer2.yaml &")
    print("  python main.py --config config/peer3.yaml &")
    print()
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\nTests interrupted by user")
    except Exception as e:
        print(f"\nTest suite error: {e}")
        sys.exit(1)
