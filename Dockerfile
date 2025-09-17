# Dockerfile para Sistema P2P
FROM python:3.11-slim

# Instalar dependencias del sistema
RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Establecer directorio de trabajo
WORKDIR /app

# Copiar requirements e instalar dependencias Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copiar código fuente
COPY . .

# Crear directorios necesarios
RUN mkdir -p files logs config

# Generar stubs gRPC
RUN python -m grpc_tools.protoc \
    --proto_path=proto \
    --python_out=. \
    --grpc_python_out=. \
    proto/*.proto

# Crear usuario no root para seguridad
RUN groupadd -r p2puser && useradd -r -g p2puser p2puser
RUN chown -R p2puser:p2puser /app
USER p2puser

# Exponer puertos (REST y gRPC)
EXPOSE 8001 9001

# Variables de entorno por defecto
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# Comando por defecto
CMD ["python", "main.py", "--config", "config/peer1.yaml"]
