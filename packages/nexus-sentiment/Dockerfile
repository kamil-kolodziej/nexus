FROM python:3.12-slim AS builder

# uv exists only in this stage; the final image has neither uv nor dev dependencies.
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

# Selects which sentiment processor's deps are baked into the image.
# Same variable is read at runtime by pydantic-settings to pick the processor —
# wire both off this single value so the image and the running service agree.
# "finbert" installs the [finbert] extra (transformers + the CPU build of torch; the image
# is about 1.4 GB, plus ~440 MB model download on first run, which docker-compose.yml keeps in a
# volume). "vader" keeps it at ~180 MB.
ARG NEXUS_PROCESSOR_TYPE=vader

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /app

# Dependency layer: manifests and the lock file only, so it is cached until they change.
# Every workspace member is listed because the lock file covers all of them.
COPY pyproject.toml uv.lock .python-version ./
COPY packages/nexus-common/pyproject.toml packages/nexus-common/
COPY packages/nexus-ingestion/pyproject.toml packages/nexus-ingestion/
COPY packages/nexus-sentiment/pyproject.toml packages/nexus-sentiment/
RUN extra=""; \
    if [ "$NEXUS_PROCESSOR_TYPE" = "finbert" ]; then extra="--extra finbert"; fi; \
    uv sync --locked --no-dev --no-editable --no-install-workspace --package nexus-sentiment $extra

COPY packages/nexus-common/ packages/nexus-common/
COPY packages/nexus-sentiment/ packages/nexus-sentiment/
RUN extra=""; \
    if [ "$NEXUS_PROCESSOR_TYPE" = "finbert" ]; then extra="--extra finbert"; fi; \
    uv sync --locked --no-dev --no-editable --package nexus-sentiment $extra

FROM python:3.12-slim

# The home directory is writable so the Hugging Face cache (finbert model download) works
# for the non-root user.
# The services run from /opt/venv; the base image's pip is unused and only adds CVEs.
RUN groupadd --system nexus \
    && useradd --system --gid nexus --create-home --shell /usr/sbin/nologin nexus \
    && mkdir -p /home/nexus/.cache/huggingface \
    && chown -R nexus:nexus /home/nexus \
    && python -m pip uninstall --yes --root-user-action=ignore pip

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    HF_HOME=/home/nexus/.cache/huggingface

WORKDIR /app
COPY data/ data/
USER nexus

EXPOSE 8081

# /health answers only after the model is loaded; FinBERT downloads ~440 MB on first run.
HEALTHCHECK --interval=30s --timeout=5s --start-period=300s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8081/health')" || exit 1

ENTRYPOINT ["python", "-m", "nexus_sentiment.main"]
