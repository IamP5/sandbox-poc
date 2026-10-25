FROM python:3.13-slim
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates ripgrep && rm -rf /var/lib/apt/lists/* \
 && useradd -u 10001 -m runner
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv pip install --system --no-cache ".[runner]" pytest
USER 10001
ENV HOME=/workspace/home WORKSPACE=/workspace/repo AIDLC_INPUT_DIR=/etc/aidlc
ENTRYPOINT ["python", "-m", "aidlc.runner"]
