#!/bin/bash
# Script para iniciar múltiples peers en Linux/Mac

echo "🚀 Iniciando Sistema P2P - Multi Peer"
echo "====================================="

# Verificar que Python está disponible
if ! command -v python3 &> /dev/null; then
    echo "❌ Error: Python3 no encontrado"
    exit 1
fi

# Función para manejar Ctrl+C
cleanup() {
    echo ""
    echo "🛑 Deteniendo peers..."
    jobs -p | xargs -r kill
    exit 0
}

trap cleanup SIGINT SIGTERM

# Crear directorios si no existen
mkdir -p logs files/{peer1,peer2,peer3}/{shared,downloads,temp}
echo "📁 Directorios verificados"

# Verificar dependencias
echo "📦 Verificando dependencias..."
if ! python3 -c "import fastapi" &> /dev/null; then
    echo "📦 Instalando dependencias..."
    pip3 install -r requirements.txt
fi

# Generar stubs gRPC si no existen
if [ ! -f "proto/p2p_pb2.py" ]; then
    echo "🔧 Generando stubs gRPC..."
    python3 -m grpc_tools.protoc --proto_path=proto --python_out=. --grpc_python_out=. proto/*.proto
fi

echo "🌐 Iniciando peers..."

# Iniciar Peer 1 (Directory Service)
echo "📡 Iniciando Peer 1 (Directory)..."
python3 main.py --config config/peer1.yaml &
PEER1_PID=$!

# Esperar un poco antes de iniciar el siguiente
sleep 3

# Iniciar Peer 2
echo "📄 Iniciando Peer 2 (Files)..."
python3 main.py --config config/peer2.yaml &
PEER2_PID=$!

# Esperar un poco antes de iniciar el siguiente
sleep 3

# Iniciar Peer 3
echo "📁 Iniciando Peer 3 (Files)..."
python3 main.py --config config/peer3.yaml &
PEER3_PID=$!

echo ""
echo "✅ Peers iniciados con PIDs: $PEER1_PID, $PEER2_PID, $PEER3_PID"
echo ""
echo "📋 URLs de los peers:"
echo "  Peer 1: http://localhost:8001"
echo "  Peer 2: http://localhost:8002"
echo "  Peer 3: http://localhost:8003"
echo ""
echo "🖥️ Para usar el CLI (en otra terminal):"
echo "  python3 cli.py --peer-url http://localhost:8001 --interactive"
echo ""
echo "🧪 Para ejecutar pruebas (en otra terminal):"
echo "  python3 run_tests.py"
echo ""
echo "⚠️ Presionar Ctrl+C para detener todos los peers..."

# Esperar indefinidamente hasta Ctrl+C
wait
