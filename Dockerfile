FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps git && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[local,dev]"
# Fetch the Delta jars now so the container starts quickly.
RUN python -c "from lakehouse.store import spark_session; spark_session()"
COPY . .
CMD ["sh", "-c", "lakehouse demo && lakehouse report"]
