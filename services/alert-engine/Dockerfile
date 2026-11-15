FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY alert_engine ./alert_engine

RUN useradd --create-home --uid 10005 alertengine
USER alertengine

ENTRYPOINT ["python", "-m", "alert_engine.main"]
