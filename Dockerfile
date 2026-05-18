FROM python:3.11-slim
WORKDIR /app
RUN pip install flask redis psycopg2-binary --no-cache-dir
COPY app.py worker.py ./
CMD ["python", "app.py"]