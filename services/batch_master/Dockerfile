FROM python:3.12-slim

WORKDIR /app

COPY services/batch_master/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/common /app/services/common
COPY services/batch_master/app /app/app

ENV PYTHONPATH=/app/services/common
ENV BATCH_PORT=7300
ENV FS_MASTER_URL=http://fs-master:7100

EXPOSE 7300

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "7300", "--no-access-log"]
