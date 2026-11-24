FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.3.9" "APScheduler==3.11.3"
# Larger downloads: a long timeout and more retries, so a slow connection does not fail the build.
RUN pip install --no-cache-dir --default-timeout=300 --retries 10 \
    "numpy==2.5.3" "pandas==3.0.5" "pandera==0.36.0"
COPY collector.py irrigation_server.py pipeline.py schemas.py regions.csv ./
COPY sample/ sample/
COPY irrigation/ irrigation/
USER 10001:10001
CMD ["python", "irrigation_server.py"]
