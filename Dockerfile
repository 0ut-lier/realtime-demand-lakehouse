FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
COPY scripts ./scripts
COPY kafka ./kafka
COPY spark ./spark
COPY sql ./sql

RUN pip install --no-cache-dir -e .

EXPOSE 8000
CMD ["uvicorn", "lakehouse.api:app", "--host", "0.0.0.0", "--port", "8000"]
