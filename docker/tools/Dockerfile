# Lightweight Python tools image: simulator, Kafka producer, stack checks, lag monitor, benchmark harness.
FROM python:3.12-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /opt/app
CMD ["python", "scripts/check_stack.py"]
