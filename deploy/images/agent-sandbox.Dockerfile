# The OpenSandbox Pool image: the aidlc runner, the agent CLIs it can drive, and the toolchains agents build with
# (Node and Angular, JDK and Maven, headless Chromium). Packages come through the in-cluster package-mirror.
FROM node:22-trixie-slim AS node
FROM eclipse-temurin:25.0.4.1_1-jdk AS jdk
FROM maven:3.9.16-eclipse-temurin-25 AS maven

FROM python:3.13-slim-trixie
ARG TARGETARCH
ARG CLAUDE_CODE_VERSION=2.1.310
ARG COPILOT_VERSION=1.0.103
ARG CODEX_VERSION=0.164.0
ARG KIRO_VERSION=2.34.0
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates ripgrep curl xz-utils procps unzip \
 && rm -rf /var/lib/apt/lists/* && useradd -u 10001 -m runner
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx
COPY --from=jdk /opt/java/openjdk /opt/java/openjdk
COPY --from=maven /usr/share/maven /opt/maven
COPY deploy/images/maven-settings.xml /etc/maven/settings.xml
RUN ln -s /opt/java/openjdk/bin/* /opt/maven/bin/mvn /usr/local/bin/
# Headless Chromium for Playwright, ng test in a browser and Karma's CHROME_BIN. gVisor gives no user namespaces to
# Chromium's sandbox, so the wrappers pass --no-sandbox; the pod itself is the sandbox.
ARG ANGULAR_CLI_VERSION=22.2.4
ARG PLAYWRIGHT_VERSION=1.64.1
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/ms-playwright
RUN npm install -g --no-fund --no-audit "@angular/cli@${ANGULAR_CLI_VERSION}" "playwright@${PLAYWRIGHT_VERSION}" \
 && playwright install --with-deps --only-shell chromium \
 && rm -rf /var/lib/apt/lists/* && npm cache clean --force && chmod -R a+rX /opt/ms-playwright \
 && shell=$(find /opt/ms-playwright -type f \( -name headless_shell -o -name chrome-headless-shell \) | head -1) \
 && test -x "$shell" \
 && printf '#!/bin/sh\nexec %s --no-sandbox --disable-dev-shm-usage "$@"\n' "$shell" > /usr/local/bin/google-chrome \
 && chmod 755 /usr/local/bin/google-chrome && ln -s google-chrome /usr/local/bin/chromium
RUN npm install -g --no-fund --no-audit \
      "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" "@github/copilot@${COPILOT_VERSION}" "@openai/codex@${CODEX_VERSION}" \
 && npm cache clean --force
# The live path's ACP agents. They run the CLIs pinned above (CLAUDE_CODE_EXECUTABLE, CODEX_PATH, COPILOT_CLI_PATH
# in runner/dialects.py), so the second copy of each CLI they carry as a platform package is deleted: npm -g ignores
# --omit=optional.
ARG CLAUDE_AGENT_ACP_VERSION=0.95.0
ARG CODEX_ACP_VERSION=2.2.2
RUN npm install -g --no-fund --no-audit --ignore-scripts \
      "@agentclientprotocol/claude-agent-acp@${CLAUDE_AGENT_ACP_VERSION}" "@agentclientprotocol/codex-acp@${CODEX_ACP_VERSION}" \
 && rm -rf /usr/local/lib/node_modules/@agentclientprotocol/claude-agent-acp/node_modules/@anthropic-ai/claude-agent-sdk-* \
           /usr/local/lib/node_modules/@agentclientprotocol/codex-acp/node_modules/@openai/codex-* \
 && npm cache clean --force
COPY deploy/images/copilot-acp /opt/aidlc/copilot-acp
RUN cd /opt/aidlc/copilot-acp && npm ci --no-fund --no-audit --omit=optional --ignore-scripts && npm cache clean --force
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
# What agents read about this environment. Claude Code also loads it as managed memory.
COPY deploy/images/sandbox-environment.md /etc/aidlc/ENVIRONMENT.md
COPY deploy/images/sandbox-environment.md /etc/claude-code/CLAUDE.md
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv pip install --system --no-cache ".[runner]" pytest
USER 10001
ENV HOME=/workspace/home WORKSPACE=/workspace/repo AIDLC_INPUT_DIR=/etc/aidlc
# The runner hands exactly the names in AIDLC_TOOLCHAIN_ENV to agents and verify commands (runner/daemon.py).
ENV NPM_CONFIG_REGISTRY=http://package-mirror.aidlc-system:8080/npm/ \
    NPM_CONFIG_UPDATE_NOTIFIER=false \
    MVNW_REPOURL=http://package-mirror.aidlc-system:8080/maven2 \
    MAVEN_ARGS="-gs /etc/maven/settings.xml -Dmaven.repo.local=/workspace/home/.m2/repository" \
    SPRING_INITIALIZR_URL=http://package-mirror.aidlc-system:8080/initializr \
    JAVA_HOME=/opt/java/openjdk \
    CHROME_BIN=/usr/local/bin/google-chrome \
    NODE_PATH=/usr/local/lib/node_modules \
    NG_CLI_ANALYTICS=false
ENV AIDLC_TOOLCHAIN_ENV="NPM_CONFIG_REGISTRY NPM_CONFIG_UPDATE_NOTIFIER MVNW_REPOURL MAVEN_ARGS SPRING_INITIALIZR_URL JAVA_HOME CHROME_BIN PLAYWRIGHT_BROWSERS_PATH NODE_PATH NG_CLI_ANALYTICS"
