FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY enricher ./enricher

RUN useradd --create-home --uid 10002 enricher
USER enricher

# Same image serves the consumer (default) and the seed job (override with `python -m enricher.seed`)
ENTRYPOINT ["python", "-m"]
CMD ["enricher.main"]
