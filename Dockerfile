FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.3.9"
COPY collector.py irrigation_server.py load_db.py ./
COPY sample/ sample/
COPY irrigation/ irrigation/
USER 10001:10001
CMD ["python", "irrigation_server.py"]
