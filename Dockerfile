FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Railway provides PORT; the app binds to 0.0.0.0 by default.
EXPOSE 5000

CMD ["sh", "-c", "ulimit -n 65535 2>/dev/null || true; exec python app.py"]
