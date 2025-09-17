#!/usr/bin/env python3
"""
Script de configuración inicial para Sistema P2P.
Genera stubs gRPC, crea directorios y configura el entorno.
"""

import os
import sys
import subprocess
from pathlib import Path

def run_command(command, description):
    """Ejecuta un comando y maneja errores"""
    print(f"📋 {description}...")
    try:
        result = subprocess.run(command, shell=True, check=True, 
                               capture_output=True, text=True)
        print(f"   ✅ {description} completado")
        return True
    except subprocess.CalledProcessError as e:
        print(f"   ❌ Error en {description}:")
        print(f"      {e.stderr}")
        return False

def create_directories():
    """Crea estructura de directorios necesarios"""
    print("📁 Creando estructura de directorios...")
    
    directories = [
        "files/peer1/shared",
        "files/peer1/downloads", 
        "files/peer1/temp",
        "files/peer2/shared",
        "files/peer2/downloads",
        "files/peer2/temp", 
        "files/peer3/shared",
        "files/peer3/downloads",
        "files/peer3/temp",
        "files/peer4/shared",
        "files/peer4/downloads", 
        "files/peer4/temp",
        "logs",
        "temp"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)
        print(f"   ✅ {directory}")

def generate_grpc_stubs():
    """Genera stubs de gRPC desde archivos .proto"""
    print("🔧 Generando stubs gRPC...")
    
    command = (
        "python -m grpc_tools.protoc "
        "--proto_path=proto "
        "--python_out=. "
        "--grpc_python_out=. "
        "proto/*.proto"
    )
    
    return run_command(command, "Generación de stubs gRPC")

def install_dependencies():
    """Instala dependencias de Python"""
    print("📦 Instalando dependencias...")
    
    command = "pip install -r requirements.txt"
    return run_command(command, "Instalación de dependencias")

def setup_environment():
    """Configura variables de entorno"""
    print("🌍 Configurando entorno...")
    
    # Crear archivo .env si no existe
    env_file = Path(".env")
    if not env_file.exists():
        env_content = """# Variables de entorno para Sistema P2P
PYTHONPATH=.
PYTHONUNBUFFERED=1
P2P_LOG_LEVEL=INFO
P2P_BASE_PORT=8001
P2P_GRPC_BASE_PORT=9001
"""
        env_file.write_text(env_content)
        print("   ✅ Archivo .env creado")
    else:
        print("   ℹ️ Archivo .env ya existe")

def main():
    """Función principal de configuración"""
    print("🚀 Sistema P2P - Script de Configuración Inicial")
    print("=" * 50)
    
    # Verificar que estamos en el directorio correcto
    if not Path("main.py").exists():
        print("❌ Error: Ejecutar desde el directorio raíz del proyecto")
        sys.exit(1)
    
    success = True
    
    # Pasos de configuración
    create_directories()
    
    if not install_dependencies():
        success = False
    
    if not generate_grpc_stubs():
        success = False
        print("⚠️ Los stubs gRPC se generarán automáticamente al ejecutar main.py")
    
    setup_environment()
    
    print("\n" + "=" * 50)
    if success:
        print("✅ Configuración completada exitosamente!")
        print("\n📋 Próximos pasos:")
        print("1. Ejecutar peers individualmente:")
        print("   python main.py --config config/peer1.yaml")
        print("   python main.py --config config/peer2.yaml")
        print("   python main.py --config config/peer3.yaml")
        print("\n2. O usar Docker:")
        print("   docker-compose up -d")
        print("\n3. Probar el CLI:")
        print("   python cli.py --peer-url http://localhost:8001 --interactive")
        print("\n4. Ejecutar pruebas:")
        print("   python run_tests.py")
    else:
        print("❌ Configuración completada con errores")
        print("   Revisar los mensajes de error anteriores")

if __name__ == "__main__":
    main()
