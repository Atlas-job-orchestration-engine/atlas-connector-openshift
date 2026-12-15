# Build from the repository root so this connector's sources can be copied in:
#   docker build -f apps/codebase-health/Dockerfile -t localhost/atlas-apps/codebase-health:1 .
FROM python:3.12-slim
LABEL org.opencontainers.image.title="atlas-apps/codebase-health" org.opencontainers.image.description="Atlas example job"
WORKDIR /app
COPY apps/codebase-health/main.py /app/main.py
# Sources only (see .dockerignore): a snapshot of the code at build time.
COPY adapter/src /src/adapter/src
COPY agent/src /src/agent/src
COPY platform /src/platform
USER 65534:65534
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
CMD ["python", "/app/main.py"]
