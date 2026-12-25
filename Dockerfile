# All-in-one image: embedded Temporal dev server + worker + Flight/Hotel/Help Desk agents + web UI.
# Works on Hugging Face Spaces (Docker), Render, and any VM with Docker (amd64 or arm64).
FROM python:3.12-slim

# Bake the Temporal CLI into the image (it provides `temporal server start-dev`),
# so the container never downloads it at start-up.
ARG TEMPORAL_CLI_VERSION=latest
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ARCH="$(dpkg --print-architecture)" \
 && curl -fsSL "https://temporal.download/cli/archive/${TEMPORAL_CLI_VERSION}?platform=linux&arch=${ARCH}" -o /tmp/temporal.tgz \
 && tar -xzf /tmp/temporal.tgz -C /usr/local/bin temporal \
 && rm /tmp/temporal.tgz \
 && temporal --version

# Hugging Face Spaces run containers as uid 1000; using it everywhere keeps one image.
RUN useradd -m -u 1000 user
WORKDIR /home/user/app

COPY requirements-deploy.txt .
RUN pip install --no-cache-dir -r requirements-deploy.txt

COPY --chown=user . .
# WORKDIR created the folder as root, but the next steps write to it
RUN chown user:user /home/user/app
USER user
RUN mkdir -p /home/user/data

# RAG help desk: build the vector store into the image (it lives in /home/user/app/data/rag,
# outside the /home/user/data volume, so a mounted volume doesn't hide it). This downloads
# the FastEmbed models once. RAG_WIKIVOYAGE=1 also fetches the Wikivoyage guides
# (a few minutes; articles that fail are skipped, the build still succeeds).
ARG RAG_WIKIVOYAGE=1
RUN if [ "$RAG_WIKIVOYAGE" = "1" ]; then python main.py ingest --wikivoyage; \
    else python main.py ingest; fi

# PORT: hosts like Render override it; Hugging Face expects 7860.
# TRIPS_DB_FILE: Temporal history (SQLite). Mount a volume on /home/user/data to keep trips.
# WEB_EXTRA_ARGS: e.g. "--allow-claude" (then also set the ANTHROPIC_API_KEY secret).
# A2A_RAG_LLM: "extractive" (free, default here) or "sonnet" (needs ANTHROPIC_API_KEY).
# A2A_RAG=0 turns the help desk off (saves ~150 MB of RAM on small hosts).
ENV PORT=7860 \
    A2A_RAG_LLM=extractive \
    HF_HUB_OFFLINE=1 \
    TEMPORAL_CLI_PATH=/usr/local/bin/temporal \
    TRIPS_DB_FILE=/home/user/data/trips.db \
    WEB_EXTRA_ARGS="" \
    PYTHONUNBUFFERED=1

EXPOSE 7860
HEALTHCHECK --interval=30s --timeout=5s --start-period=40s \
  CMD python -c "import os,urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"PORT\"]}/healthz', timeout=4)"

CMD ["sh", "-c", "exec python main.py --quiet web --host 0.0.0.0 $WEB_EXTRA_ARGS"]
