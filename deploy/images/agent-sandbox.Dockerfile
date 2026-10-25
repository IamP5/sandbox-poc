# The OpenSandbox Pool image: the aidlc runner plus the agent CLIs it can drive.
FROM node:22-trixie-slim AS node

FROM python:3.13-slim-trixie
ARG TARGETARCH
ARG CLAUDE_CODE_VERSION=2.1.310
ARG COPILOT_VERSION=1.0.103
ARG CODEX_VERSION=0.164.0
ARG KIRO_VERSION=2.34.0
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates ripgrep curl xz-utils procps \
 && rm -rf /var/lib/apt/lists/* && useradd -u 10001 -m runner
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && npm install -g --no-fund --no-audit \
      "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" "@github/copilot@${COPILOT_VERSION}" "@openai/codex@${CODEX_VERSION}" \
 && npm cache clean --force
# Kiro is not on npm. The sha256s come from https://prod.download.cli.kiro.dev/stable/latest/manifest.json at 2.34.0.
ARG KIRO_SHA256_AARCH64=b0449cd5ef4c9903a47c03504116c95c71d46d7e688816847e56507c205fb4a3
ARG KIRO_SHA256_X86_64=11dce9286cf7401079cf4eac02a3d5982daac16a346d880109ec7b4a0b941040
RUN arch=$([ "$TARGETARCH" = arm64 ] && echo aarch64 || echo x86_64) \
 && sha=$([ "$arch" = aarch64 ] && echo "$KIRO_SHA256_AARCH64" || echo "$KIRO_SHA256_X86_64") \
 && curl -fsSL "https://prod.download.cli.kiro.dev/stable/${KIRO_VERSION}/kirocli-${arch}-linux.tar.xz" -o /tmp/kiro.tar.xz \
 && echo "${sha}  /tmp/kiro.tar.xz" | sha256sum -c - \
 && mkdir -p /opt/kiro && tar -xJf /tmp/kiro.tar.xz -C /opt/kiro && rm /tmp/kiro.tar.xz \
 && find /opt/kiro -type f -name 'kiro-cli*' -perm -u+x -exec ln -sf {} /usr/local/bin/ \;
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv pip install --system --no-cache ".[runner]" pytest
USER 10001
ENV HOME=/workspace/home WORKSPACE=/workspace/repo AIDLC_INPUT_DIR=/etc/aidlc
