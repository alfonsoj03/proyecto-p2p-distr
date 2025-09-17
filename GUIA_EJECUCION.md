# Guía de Ejecución - Sistema P2P

## 🚀 Inicio Rápido

### Opción 1: Docker (Recomendado)
```bash
# Clonar y navegar al proyecto
cd p2p-file-sharing

# Iniciar red completa
docker-compose up -d

# Verificar estado
docker-compose ps
docker-compose logs -f peer1
```

### Opción 2: Ejecución Nativa

#### Windows
```batch
# Configurar entorno
python scripts/setup.py

# Iniciar peers
scripts\start_peers.bat
```

#### Linux/Mac
```bash
# Configurar entorno
python3 scripts/setup.py

# Hacer ejecutable y iniciar
chmod +x scripts/start_peers.sh
./scripts/start_peers.sh
```

## 🖥️ Uso del CLI Interactivo

### Conectar al Sistema
```bash
python cli.py --peer-url http://localhost:8001 --interactive
```

### Comandos Disponibles
```
P2P> peers                    # Listar peers conectados
P2P> search "document"        # Buscar archivos
P2P> download <file_id>       # Descargar archivo
P2P> upload ./archivo.txt     # Subir archivo
P2P> transfers               # Ver transferencias activas
P2P> info <file_id>          # Información de archivo
P2P> help                    # Mostrar ayuda
P2P> quit                    # Salir
```

## 🧪 Ejecutar Pruebas

### Suite Completa
```bash
# Asegurarse que los peers estén corriendo
python run_tests.py
```

### Pruebas Específicas
```bash
# Solo conectividad
python -c "
import asyncio
from run_tests import P2PTestSuite
suite = P2PTestSuite()
asyncio.run(suite.test_peer_connectivity())
"
```

## 📊 Monitoreo

### URLs de Servicios
- **Peer 1 (Directory)**: http://localhost:8001
- **Peer 2 (Files)**: http://localhost:8002  
- **Peer 3 (Files)**: http://localhost:8003

### Health Check
```bash
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health
```

### Estadísticas de Red
```bash
curl http://localhost:8001/stats/network
```

## 🔧 Configuración Avanzada

### Variables de Entorno
```bash
export P2P_LOG_LEVEL=DEBUG
export P2P_BASE_PORT=8001
export P2P_ENABLE_COMPRESSION=true
```

### Configuración Personalizada
Editar archivos en `config/`:
- `peer1.yaml` - Nodo directorio principal
- `peer2.yaml` - Nodo de archivos  
- `peer3.yaml` - Nodo de archivos
- `peer4.yaml` - Nodo adicional

### Agregar Más Peers
```yaml
# config/peer5.yaml
peer_id: "peer_005"
name: "Custom Peer 5"
rest_port: 8005
grpc_port: 9005
friend_peers:
  - "http://localhost:8001"
```

## 🐳 Docker Avanzado

### Escalar Peers
```bash
# Agregar peer adicional
docker-compose --profile extended up peer4 -d

# Escalar horizontalmente
docker-compose up -d --scale peer2=2
```

### Logs y Debugging
```bash
# Ver logs específicos
docker-compose logs -f peer1
docker-compose logs --tail=100 peer2

# Entrar a contenedor
docker exec -it p2p_peer1 bash
```

### Volumes y Persistencia
```bash
# Backup de archivos
docker cp p2p_peer1:/app/files ./backup/

# Restaurar archivos
docker cp ./backup/ p2p_peer1:/app/files/
```

## 🔄 Operaciones Comunes

### Reiniciar Servicios
```bash
# Docker
docker-compose restart

# Nativo
pkill -f "python main.py"
./scripts/start_peers.sh
```

### Limpiar Datos
```bash
# Limpiar archivos temporales
rm -rf files/*/downloads/*
rm -rf files/*/temp/*
rm -rf logs/*

# Reset completo Docker
docker-compose down -v
docker-compose up -d
```

### Backup y Restore
```bash
# Backup configuración
tar -czf backup.tar.gz config/ files/*/examples/

# Restore
tar -xzf backup.tar.gz
```

## 🐛 Troubleshooting

### Problemas Comunes

#### Puertos en Uso
```bash
# Windows
netstat -ano | findstr :8001
taskkill /PID <PID> /F

# Linux/Mac  
lsof -i :8001
kill -9 <PID>
```

#### Dependencias Faltantes
```bash
pip install --upgrade -r requirements.txt
```

#### Problemas gRPC
```bash
# Regenerar stubs
python -m grpc_tools.protoc --proto_path=proto --python_out=. --grpc_python_out=. proto/*.proto
```

#### Docker Issues
```bash
# Rebuild completo
docker-compose down
docker system prune -f
docker-compose build --no-cache
docker-compose up -d
```

### Logs Útiles
```bash
# Ver errores específicos
grep -i error logs/*.log

# Monitorear en tiempo real
tail -f logs/peer1.log

# Docker logs
docker-compose logs --follow
```

## 📈 Optimización

### Rendimiento
- Ajustar `max_connections` en configs
- Optimizar `transfer_chunk_size`
- Configurar `heartbeat_interval`

### Recursos
- Limitar memoria Docker
- Configurar CPU limits
- Optimizar tamaño de archivos

### Red
- Usar red personalizada Docker
- Configurar DNS interno
- Optimizar timeouts

## 🎯 Casos de Uso

### Demo Básico
1. Iniciar 3 peers
2. Usar CLI para listar peers
3. Buscar archivos en red
4. Descargar archivo de ejemplo

### Prueba de Carga
1. Iniciar 4+ peers
2. Ejecutar múltiples CLI simultáneos  
3. Realizar búsquedas concurrentes
4. Monitorear rendimiento

### Tolerancia a Fallos
1. Iniciar todos los peers
2. Detener peer intermedio
3. Verificar que red sigue funcionando
4. Restart peer y verificar reconexión
