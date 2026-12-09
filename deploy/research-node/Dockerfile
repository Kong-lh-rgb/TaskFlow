# TaskFlow Python Execution Node (gRPC).
# This image is independent from the Go Alpine Worker image.
# API keys are injected at runtime (Compose env_file); they are never copied.
FROM python:3.12-slim

# Build-time proxy arguments. They are not persisted in the final image.
ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Pinned GPT Researcher SDK and gRPC runtime.
# The host validation used GPT Researcher 0.17.0.
RUN --mount=type=cache,target=/root/.cache/pip \
    http_proxy="${HTTP_PROXY}" https_proxy="${HTTPS_PROXY}" no_proxy="${NO_PROXY}" \
    HTTP_PROXY="${HTTP_PROXY}" HTTPS_PROXY="${HTTPS_PROXY}" NO_PROXY="${NO_PROXY}" \
    pip install --prefer-binary --timeout 300 --retries 20 \
        'gpt-researcher==0.17.0' \
        'grpcio==1.86.0' \
        'protobuf==7.36.2'

COPY scripts/research_runner.py /app/scripts/research_runner.py
COPY scripts/mock_research_runner.py /app/scripts/mock_research_runner.py
COPY deploy/research-node /app/research-node

RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /reports /var/lib/research-node/state \
    && chown -R app:app /app /reports /var/lib/research-node

USER app

EXPOSE 50051

CMD ["python", "/app/research-node/server.py"]
