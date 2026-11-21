# Build from this folder: docker build -t monitor-server:0.1 .
FROM python:3.10-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen && uv pip install --python .venv/bin/python "setuptools<81"  # grpcio-tools 1.48 imports pkg_resources

COPY monitor.proto server.py kafka_bridge.py heartbeat_watch.py ./
RUN uv run --no-sync python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. monitor.proto

ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
CMD ["python", "server.py"]
