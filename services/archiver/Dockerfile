FROM python:3.13-slim

# Cau hinh moi truong Python
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Dia chi Kafka mac dinh trong Docker
ENV BOOTSTRAP_SERVERS=broker:19092

# Thu muc luu tru du lieu dia chan
ENV STORAGE_DIR=/data/seismic

# Thu muc lam viec trong container
WORKDIR /app

# Cai dat thu vien phu thuoc
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Sao chep ma nguon
COPY consumer.py .
COPY archiver.py .
COPY storage_writer.py .

# Tao thu muc luu tru
RUN mkdir -p /data/seismic

# Khoi dong Archiver
CMD ["python", "consumer.py"]