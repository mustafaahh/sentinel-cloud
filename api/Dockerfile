FROM python:3.12-slim

WORKDIR /app

COPY --from=sentinel-cloud-controller:latest /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=sentinel-cloud-controller:latest /usr/local/bin /usr/local/bin

COPY api/requirements.txt .
COPY api/main.py .

# Quorum client and common version-vector library
COPY services/api/app/quorum.py ./quorum.py
COPY services/common/sentinel_common/ ./sentinel_common/

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
