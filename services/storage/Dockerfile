FROM python:3.12-slim

WORKDIR /app

# Install dependencies
COPY services/storage/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared common library and storage app
COPY services/common /app/services/common
COPY services/storage/app /app/app

# Make sentinel_common importable
ENV PYTHONPATH=/app/services/common

EXPOSE 7000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "7000"]
