FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    CWD_CONTAINER=1 CWD_CONFIG_ROOT=/config CWD_PATH_CASE=windows \
    CWD_HEALTH_FILE=/tmp/cwd-health.json TMPDIR=/scratch
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt \
    && groupadd --gid 10001 importer && useradd --uid 10001 --gid 10001 --no-create-home importer \
    && mkdir -p /scratch && chown 10001:10001 /scratch
COPY cwd_importer ./cwd_importer
COPY importer.py healthcheck.py app.py ./
USER 10001:10001
HEALTHCHECK --interval=30s --timeout=5s --start-period=90s --retries=3 CMD ["python", "/app/healthcheck.py"]
CMD ["python", "/app/app.py"]
