FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml .
COPY src src
COPY examples examples
RUN pip install --no-cache-dir .
ENTRYPOINT ["mobilitypulse"]
CMD ["--input", "examples/synthetic_trips.csv", "--zones", "examples/synthetic_zones.csv", "--source-kind", "synthetic", "--output", "runs"]
