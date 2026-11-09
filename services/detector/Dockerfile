FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY detector ./detector

RUN useradd --create-home --uid 10002 detector
USER detector

ENTRYPOINT ["python", "-m", "detector.main"]
