# One image for both server and agent. Build from this folder: docker build -t monitor:0.1 .
FROM python:3.10-slim

# top/free (procps), iostat (sysstat), ifstat: the tools collector.py calls
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps sysstat ifstat \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen

COPY monitor.proto collector.py agent.py server.py ./
RUN uv run --no-sync python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. monitor.proto

# unbuffered so `kubectl logs` shows prints at once
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
CMD ["python", "agent.py"]
