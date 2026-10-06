# Edge services image: sync worker (default), retention pruner and demo
# simulator — three entrypoints, one image (see docker-compose.yml).
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY db.py cloud_client.py sync_worker.py pruner.py simulator.py ./

# default entrypoint: the sync worker; pruner/simulator override via compose
CMD ["python", "-u", "sync_worker.py"]
