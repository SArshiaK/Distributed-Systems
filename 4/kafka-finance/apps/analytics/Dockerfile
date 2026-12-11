FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared ./shared
COPY apps/__init__.py ./apps/__init__.py
COPY apps/analytics ./apps/analytics

ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "apps.analytics.main"]
