FROM python:3.11-slim

WORKDIR /app

# Copiar o proto
COPY chat.proto .

# Copiar o código do worker
COPY worker_message.py .

ENV PYTHONUNBUFFERED=1

# Dependências do worker
RUN pip install --no-cache-dir \
    aiokafka \
    motor \
    grpcio \
    grpcio-tools \
    protobuf \
    uvloop \
    pydantic \
	aiohttp \
	prometheus_client

# Gerar arquivos gRPC
RUN python -m grpc_tools.protoc \
    --python_out=. \
    --grpc_python_out=. \
    --proto_path=. \
    chat.proto

CMD ["python", "-u", "worker_message.py"]
