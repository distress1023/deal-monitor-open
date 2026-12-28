# xianbao-pusher: runs the official 线报酷 hosted script UNMODIFIED (zero third-party deps).
# The script is downloaded at build time from the official URL and pinned by SHA-256.
# Third-party script rights belong to their original authors and are not covered by MIT.
# Reviewed version: VER 20261224013000.
FROM python:3.11-alpine

ARG XB_PUSH_URL=https://new.xianbao.fun/zb_users/plugin/xbpush/client/xianbao_push.py
ARG XB_PUSH_SHA256=7340d53fb3d4360e36d06853eb59a87f5d0b4a644ed656a56e697feef78b573f

LABEL org.opencontainers.image.title="xianbao-pusher" \
      org.opencontainers.image.description="Official xianbao_push.py hosted pusher (unmodified, sha256 pinned)" \
      xianbao_push.version="20261224013000" \
      xianbao_push.sha256="7340d53fb3d4360e36d06853eb59a87f5d0b4a644ed656a56e697feef78b573f" \
      xianbao_push.source="https://new.xianbao.fun/zb_users/plugin/xbpush/client/xianbao_push.py"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 1000 app \
    && adduser -S -D -H -u 1000 -G app -h /app app \
    && mkdir -p /app/data \
    && wget -q -T 60 -O /app/xianbao_push.py "${XB_PUSH_URL}" \
    && echo "${XB_PUSH_SHA256}  /app/xianbao_push.py" | sha256sum -c - \
    && chmod 0555 /app/xianbao_push.py \
    && chown -R app:app /app

WORKDIR /app/data
USER 1000:1000

# Data dir = cwd = /app/data (persisted watermark/lock/cache files live here)
CMD ["python3", "/app/xianbao_push.py"]
