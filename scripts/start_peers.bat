@echo off
REM Script para iniciar múltiples peers en Windows

echo 🚀 Iniciando Sistema P2P - Multi Peer
echo =====================================

REM Verificar que Python está disponible
python --version >nul 2>&1
if %errorlevel% neq 0 (
    echo ❌ Error: Python no encontrado en PATH
    pause
    exit /b 1
)

REM Crear directorios si no existen
if not exist "logs" mkdir logs
if not exist "files\peer1" mkdir files\peer1
if not exist "files\peer2" mkdir files\peer2  
if not exist "files\peer3" mkdir files\peer3

echo 📁 Directorios verificados

REM Instalar dependencias si es necesario
echo 📦 Verificando dependencias...
pip show fastapi >nul 2>&1
if %errorlevel% neq 0 (
    echo 📦 Instalando dependencias...
    pip install -r requirements.txt
)

REM Generar stubs gRPC si no existen
if not exist "proto\p2p_pb2.py" (
    echo 🔧 Generando stubs gRPC...
    python -m grpc_tools.protoc --proto_path=proto --python_out=. --grpc_python_out=. proto/*.proto
)

echo 🌐 Iniciando peers...

REM Iniciar Peer 1 (Directory Service)
echo 📡 Iniciando Peer 1 (Directory)...
start "Peer 1 - Directory" cmd /k "python main.py --config config/peer1.yaml"

REM Esperar un poco antes de iniciar el siguiente
timeout /t 3 /nobreak >nul

REM Iniciar Peer 2  
echo 📄 Iniciando Peer 2 (Files)...
start "Peer 2 - Files" cmd /k "python main.py --config config/peer2.yaml"

REM Esperar un poco antes de iniciar el siguiente
timeout /t 3 /nobreak >nul

REM Iniciar Peer 3
echo 📁 Iniciando Peer 3 (Files)...
start "Peer 3 - Files" cmd /k "python main.py --config config/peer3.yaml"

echo.
echo ✅ Peers iniciados en ventanas separadas
echo.
echo 📋 URLs de los peers:
echo   Peer 1: http://localhost:8001
echo   Peer 2: http://localhost:8002  
echo   Peer 3: http://localhost:8003
echo.
echo 🖥️ Para usar el CLI:
echo   python cli.py --peer-url http://localhost:8001 --interactive
echo.
echo 🧪 Para ejecutar pruebas:
echo   python run_tests.py
echo.
echo ⚠️ Presionar cualquier tecla para salir...
pause >nul
