FROM python:3.12-slim AS builder

# uv exists only in this stage; the final image has neither uv nor dev dependencies.
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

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
RUN uv sync --locked --no-dev --no-editable --no-install-workspace --package nexus-ingestion

COPY packages/nexus-common/ packages/nexus-common/
COPY packages/nexus-ingestion/ packages/nexus-ingestion/
RUN uv sync --locked --no-dev --no-editable --package nexus-ingestion

FROM python:3.12-slim

# The services run from /opt/venv; the base image's pip is unused and only adds CVEs.
RUN groupadd --system nexus \
    && useradd --system --gid nexus --create-home --shell /usr/sbin/nologin nexus \
    && python -m pip uninstall --yes --root-user-action=ignore pip

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

WORKDIR /app
USER nexus

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')" || exit 1

ENTRYPOINT ["python", "-m", "nexus_ingestion.main"]
