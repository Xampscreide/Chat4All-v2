FROM python:3.11-slim

WORKDIR /app

# Copiar o código do worker
COPY worker_outbox.py .
COPY connectors connectors

# Dependências do worker
RUN pip install --no-cache-dir \
    aiokafka 

CMD ["python", "-u", "worker_outbox.py"]
