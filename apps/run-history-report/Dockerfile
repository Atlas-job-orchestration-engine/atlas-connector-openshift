FROM python:3.12-slim
LABEL org.opencontainers.image.title="atlas-apps/run-history-report" org.opencontainers.image.description="Atlas example job"
WORKDIR /app
COPY main.py /app/main.py
USER 65534:65534
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
CMD ["python", "/app/main.py"]
