FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN python -c "import duckdb; duckdb.sql('INSTALL iceberg'); duckdb.sql('INSTALL avro')"
COPY *.py ./
ENV PYTHONUNBUFFERED=1
