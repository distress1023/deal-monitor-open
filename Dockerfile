FROM python:3.11-slim

LABEL org.opencontainers.image.title="deal-monitor" \
      org.opencontainers.image.version="1.1.30" \
      org.opencontainers.image.licenses="MIT"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Shanghai \
    DEBIAN_FRONTEND=noninteractive

# tzdata so TZ=Asia/Shanghai is honoured by the OS / logs.
# fonts-wqy-zenhei provides /usr/share/fonts/truetype/wqy/wqy-zenhei.ttc for the
# optional WeCom poster renderer (WenQuanYi Zen Hei: GPLv2 with font embedding
# exception, installed from the Debian repository; no fonts are downloaded at runtime).
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata fonts-wqy-zenhei \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir --only-binary=Pillow -r requirements.txt

# Run as an unprivileged UID/GID that matches the typical host bind-mount owner (uid 1000)
RUN groupadd --gid 1000 app \
    && useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /app/data /app/logs /app/config

COPY app ./app
COPY config/rules.example.yaml ./config/rules.example.yaml

# Make sure code/config are world-readable even if the build context came from a
# restrictive host filesystem, and keep runtime dirs writable by the app user.
RUN chmod -R a+rX /app/app /app/config \
    && chown -R app:app /app/data /app/logs

USER 1000:1000

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
