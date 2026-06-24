FROM python:3.11-slim

WORKDIR /app

COPY auto_heal_monitor.py .

RUN pip install --no-cache-dir \
	docker

CMD ["python", "-u", "auto_heal_monitor.py"]