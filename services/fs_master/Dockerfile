FROM python:3.12-slim

WORKDIR /app

COPY services/fs_master/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.yaml /app/config.yaml
COPY services/common /app/services/common
COPY services/fs_master/app /app/app

ENV PYTHONPATH=/app/services/common
ENV DATA_DIR=/data
ENV CONFIG_PATH=/app/config.yaml

EXPOSE 7100

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "7100"]
