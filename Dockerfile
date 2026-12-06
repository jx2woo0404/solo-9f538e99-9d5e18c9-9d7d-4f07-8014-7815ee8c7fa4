FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    FLASK_APP=app.web:app \
    GUNICORN_CMD_ARGS="--workers 1 --threads 8 --bind 0.0.0.0:8080 --access-logfile -"

WORKDIR /opt/migration-demo
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app

EXPOSE 8080
CMD ["gunicorn", "app.web:app"]
