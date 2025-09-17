# Sistema P2P - Compartición de Archivos Distribuido

## Descripción del Proyecto

Sistema P2P (Peer-to-Peer) para compartición de archivos distribuido y descentralizado implementado con microservicios. Cada nodo contiene múltiples microservicios que soportan comunicación concurrente mediante REST API y gRPC.

## Arquitectura del Sistema

### Componentes Principales

1. **PServidor (Microservicios)**:
   - **Directory Service**: Servidor de directorio y localización de peers
   - **File Service**: Gestión e indexación de archivos locales
   - **Transfer Service**: Servicios ECO/DUMMY para upload/download

2. **PCliente**: Módulo cliente para comunicación entre peers

3. **Orquestador Principal**: Gestión unificada de peers y proceso de Bootstrap

### Características

- Red P2P no estructurada basada en servidor de directorio
- Concurrencia total en microservicios
- Comunicación dual: REST API + gRPC
- Configuración dinámica via YAML
- Descubrimiento automático de peers
- Indexación y búsqueda de archivos en la red
- Transferencias simuladas (ECO/DUMMY)
- Despliegue con Docker

## Estructura del Proyecto

```
p2p-file-sharing/
├── services/           # Microservicios PServidor
│   ├── directory/     # Servicio de directorio
│   ├── file/          # Servicio de archivos
│   └── transfer/      # Servicio de transferencias
├── client/            # Módulo PCliente
├── proto/             # Definiciones gRPC (.proto)
├── config/            # Configuraciones de peers
├── shared/            # Modelos y utilidades compartidas
├── files/             # Directorios de archivos de peers
├── main.py           # Orquestador principal
├── cli.py            # Interfaz de línea de comandos
├── docker-compose.yml # Despliegue multi-peer
└── requirements.txt   # Dependencias Python
```

## Tecnologías Utilizadas

- **Python 3.11+**
- **FastAPI**: REST APIs
- **gRPC**: Comunicación de alto rendimiento
- **AsyncIO**: Concurrencia y asincronía
- **Docker & Docker Compose**: Contenedorización
- **Protocol Buffers**: Serialización de mensajes
- **Pydantic**: Validación de datos
- **PyYAML**: Configuración dinámica

## Instalación y Configuración

### Prerrequisitos

```bash
- Python 3.11+
- Docker & Docker Compose
- pip
```

### Instalación Local

```bash
# Clonar el repositorio
git clone <repository-url>
cd p2p-file-sharing

# Instalar dependencias
pip install -r requirements.txt

# Generar stubs gRPC
python -m grpc_tools.protoc --proto_path=proto --python_out=. --grpc_python_out=. proto/*.proto
```

### Configuración

Cada peer tiene un archivo de configuración YAML con:
- IP de listening (ej: 0.0.0.0)
- Puerto de listening
- Directorio de archivos a compartir
- URLs de peers amigos (titular y suplente)

## Ejecución

### Modo Desarrollo (Local)

```bash
# Ejecutar peer individual
python main.py --config config/peer1.yaml

# Ejecutar múltiples peers
python main.py --config config/peer1.yaml &
python main.py --config config/peer2.yaml &
python main.py --config config/peer3.yaml &
```

### Modo Producción (Docker)

```bash
# Desplegar todos los peers
docker-compose up -d

# Ver logs
docker-compose logs -f
```

## Uso del Sistema

### Interfaz CLI

```bash
# Iniciar CLI interactivo
python cli.py --peer-url http://localhost:8001

# Comandos disponibles:
# - peers: Listar peers conectados
# - search <query>: Buscar archivos en la red
# - download <file_id>: Descargar archivo
# - upload <file_path>: Subir archivo
# - quit: Salir
```

### API REST

```bash
# Listar peers
GET /peers

# Buscar archivos
GET /files/search?query=<query>

# Obtener información de archivo
GET /files/{file_id}

# Subir archivo (ECO/DUMMY)
POST /transfer/upload

# Descargar archivo (ECO/DUMMY)
GET /transfer/download/{file_id}
```

## Pruebas

```bash
# Ejecutar suite completa de pruebas
python run_tests.py

# Pruebas específicas
python -m pytest tests/ -v
```

## Análisis de Resultados

El sistema soporta:
- Hasta 100+ peers concurrentes
- Transferencias simultáneas múltiples
- Tolerancia a fallos de peers
- Descubrimiento dinámico de red
- Balanceo de carga automático

## Contribución

1. Fork el proyecto
2. Crear feature branch (`git checkout -b feature/nueva-funcionalidad`)
3. Commit cambios (`git commit -am 'Agregar nueva funcionalidad'`)
4. Push a la branch (`git push origin feature/nueva-funcionalidad`)
5. Crear Pull Request

## Licencia

Proyecto académico - Universidad XYZ - Sistemas Distribuidos

## Contacto

- Autor: [Tu Nombre]
- Email: [tu.email@universidad.edu]
- Proyecto: Trabajo Final - Sistemas Distribuidos
