
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

ENV BOOTSTRAP_SERVERS=broker:19092

ENV PROCESSING_MODE=sequential
ENV PROCESS_WORKERS=2
ENV BATCH_SIZE=32
ENV POLL_TIMEOUT_MS=100
ENV PROCESS_START_METHOD=spawn

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .
COPY detector.py .
COPY sta_lta.py .
COPY parallel_processor.py .

CMD ["python", "consumer.py"]
