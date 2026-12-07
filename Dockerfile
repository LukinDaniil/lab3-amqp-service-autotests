FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY gateway.py requests_service.py equipment_service.py equipment_catalog.py messaging.py ./
EXPOSE 8080
CMD ["python", "gateway.py"]
