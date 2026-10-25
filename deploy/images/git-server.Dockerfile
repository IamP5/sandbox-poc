FROM python:3.13-slim
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/* \
 && useradd -u 10002 -m git && mkdir /repos && chown git /repos
COPY git_server.py seed-repos.sh /app/
USER 10002
ENV GIT_PROJECT_ROOT=/repos
CMD ["sh", "-c", "sh /app/seed-repos.sh && exec python /app/git_server.py"]
