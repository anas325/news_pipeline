FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

RUN pip install --no-cache-dir kafka-python==2.0.2 boto3==1.34.140

COPY kafka_consumer.py .

CMD ["python", "-u", "kafka_consumer.py"]
