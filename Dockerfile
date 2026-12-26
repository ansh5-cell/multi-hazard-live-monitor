# One image for all our Python services (pollers and processor).
# Each service in docker-compose.yml runs a different command with it.
FROM python:3.14-slim

WORKDIR /app

# Install dependencies first. Docker caches each step, so as long as
# requirements.txt does not change, rebuilding after a code edit is fast.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Then copy our code
COPY common ./common
COPY producers ./producers
COPY processor ./processor
COPY db ./db
COPY dashboard ./dashboard
COPY api ./api

# Print logs immediately instead of buffering them, so "docker compose logs" is live
ENV PYTHONUNBUFFERED=1
