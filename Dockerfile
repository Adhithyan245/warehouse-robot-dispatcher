FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY dispatcher ./dispatcher
# The load test ships in the image so it can run inside a cluster (k8s/loadtest-job.yaml).
COPY loadtest/*.py ./loadtest/

# Run as non-root
RUN useradd --create-home app
USER app

# Same image for both services; compose picks the module.
ENV SERVICE=dispatcher.order_service:app
EXPOSE 8000
CMD ["sh", "-c", "uvicorn $SERVICE --host 0.0.0.0 --port 8000 --no-access-log"]
