FROM python:3.12-slim

WORKDIR /app

COPY services/batch_worker/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/common /app/services/common
COPY services/batch_worker/app /app/app

ENV PYTHONPATH=/app/services/common
ENV DATA_DIR=/data
ENV WORKER_PORT=7310
ENV BATCH_MASTER_URL=http://batch-master:7300
ENV FS_MASTER_URL=http://fs-master:7100

EXPOSE 7310

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "7310", "--no-access-log"]
