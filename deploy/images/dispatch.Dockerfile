FROM python:3.13-slim
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/* \
 && useradd -u 10003 -m app
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv pip install --system --no-cache ".[server]"
USER 10003
ENV HOME=/tmp
EXPOSE 8080 8081
CMD ["python", "-m", "aidlc.dispatch.api"]
