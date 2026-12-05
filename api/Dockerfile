FROM python:3.12-slim

WORKDIR /app

COPY --from=sentinel-cloud-controller:latest /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=sentinel-cloud-controller:latest /usr/local/bin /usr/local/bin

COPY api/requirements.txt .
COPY api/main.py .
COPY config.yaml ./config.yaml

# Quorum client, Redis cache client, API security, voting, arena, and common library
COPY services/api/app/quorum.py ./quorum.py
COPY services/api/app/cache.py ./cache.py
COPY services/api/app/security.py ./security.py
COPY services/api/app/voting.py ./voting.py
COPY services/api/app/arena_attack.py ./arena_attack.py
COPY services/common/sentinel_common/ ./sentinel_common/

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
