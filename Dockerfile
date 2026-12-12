# Kafka magic=2 log segment workbench - runtime image.
# Deliberately uses only the Python 3.11 standard library at runtime, so the
# image stays small and has no package-supply-chain dependency.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WORKBENCH_DATA=/data

WORKDIR /opt/workbench

COPY app ./app
COPY scripts ./scripts

# Persistent data directory (mounts, uploads, export jobs, generated samples).
RUN mkdir -p /data && chmod +x scripts/entrypoint.sh

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD python -c "import urllib.request,sys; \
sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3).status==200 else 1)"

ENTRYPOINT ["scripts/entrypoint.sh"]
