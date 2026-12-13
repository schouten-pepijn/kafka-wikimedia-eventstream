# Share the Python and uv setup across the three application images.
FROM python:3.13-slim-bookworm AS python-base

COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /uvx /bin/

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    PATH="/opt/venv/bin:$PATH"

# Copy dependency metadata first so source edits do not invalidate this layer.
COPY pyproject.toml uv.lock ./

# Each image installs only the dependency group it needs.
FROM python-base AS producer

RUN uv sync --frozen --no-install-project --no-default-groups --group producer

COPY config.py kafka_delivery.py producer.py seed.py seed_lifecycle.py ./

CMD ["python", "producer.py"]

FROM python-base AS spark

# Spark runs on the Java Virtual Machine, so this image needs a Java runtime.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

RUN uv sync --frozen --no-install-project --no-default-groups --group spark

COPY config.py spark_runtime.py edit_transforms.py batch_progress.py process.py lifecycle_process.py ./

CMD ["python", "process.py"]

# Add producer and test packages to the Spark environment for development.
FROM spark AS dev

ARG TASK_VERSION=3.53.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && curl --fail --silent --show-error --location https://taskfile.dev/install.sh \
    --output /tmp/install-task.sh \
    && sh /tmp/install-task.sh -d -b /usr/local/bin "v${TASK_VERSION}" \
    && task --version \
    && rm /tmp/install-task.sh \
    && rm -rf /var/lib/apt/lists/*

RUN uv sync --frozen --no-install-project --no-default-groups \
    --group producer \
    --group spark \
    --group test

# Keep the development container running while VS Code is connected.
CMD ["sleep", "infinity"]


FROM python-base AS dashboard

RUN uv sync --frozen --no-install-project --no-default-groups --group dashboard

COPY config.py dashboard.py dashboard_data.py pageviews_analysis.py pageviews_snapshot.py ./
COPY dashboard_pages ./dashboard_pages

CMD ["streamlit", "run", "dashboard.py", "--server.address=0.0.0.0", "--server.headless=true"]
