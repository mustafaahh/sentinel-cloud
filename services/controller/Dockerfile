FROM python:3.12-slim

WORKDIR /app

COPY services/controller/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/common/sentinel_common ./sentinel_common
COPY services/controller .
COPY config.yaml ./config.yaml
COPY config ./config
COPY experiments/results ./experiments/results
COPY services/sites ./sites

EXPOSE 9000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "9000"]
