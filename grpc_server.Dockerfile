FROM python:3.11-slim

WORKDIR /app

# Copia o proto
COPY chat.proto .

# Copia o servidor depois
COPY grpc_server.py .

# Gera os arquivos pb2 automaticamente
RUN pip install --no-cache-dir grpcio grpcio-tools protobuf
RUN python -m grpc_tools.protoc \
    --python_out=. \
    --grpc_python_out=. \
    --proto_path=. \
    chat.proto

# Outras libs que o servidor usa
RUN pip install --no-cache-dir \
    kafka-python \
    pymongo \
    requests \
	grpcio \
	grpcio-tools \
	motor \
	aiohttp \
	grpcio-health-checking \
	prometheus_client
