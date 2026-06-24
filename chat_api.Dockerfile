FROM python:3.11-slim

WORKDIR /app

COPY chat_api.py .

RUN pip install --no-cache-dir \
    fastapi \
    uvicorn \
    pymongo \
    motor \
    pyjwt \
    aiokafka \
    boto3 \
    python-multipart \
    python-dotenv \
	prometheus_fastapi_instrumentator

EXPOSE 8000

CMD ["uvicorn", "chat_api:app", "--host", "0.0.0.0", "--port", "8000"]