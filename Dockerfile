FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN groupadd --system pbel && useradd --system --gid pbel --home-dir /app pbel
COPY --chown=pbel:pbel app.py connectors.py pipeline.py ./
COPY --chown=pbel:pbel frontend ./frontend

EXPOSE 8080

USER pbel
CMD ["python", "app.py"]
