FROM python:3.12-slim

WORKDIR /app

COPY services/fs_chunk/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/fs_chunk/app /app/app

ENV DATA_DIR=/data
ENV CHUNK_PORT=7200
ENV FS_MASTER_URL=http://fs-master:7100

EXPOSE 7200

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "7200"]
