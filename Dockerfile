FROM python:3.13-slim@sha256:70729b46c69b4f1e97c4822c1af3df53a1476cf5ddc6c087c0c10bc3a5678c2f

# Spark runs on the JVM (Spark 4.1 supports Java 17 and 21)
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Install uv
COPY --from=ghcr.io/astral-sh/uv:0.13.4@sha256:9f130421e930bfbdc563c00740466603f8723158e90297d07957c2294640262b /uv /uvx /bin/

# Copy (not hardlink) from the cache mount, precompile bytecode for faster startup
ENV UV_PYTHON_DOWNLOADS=0 \
    UV_NO_DEV=1 \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    PYTHONUNBUFFERED=1

# Change the working directory to the `app` directory
WORKDIR /app

# Install dependencies
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked

# Google's Hadoop connector, so Spark can read and write gs:// (the lake bucket).
# Pinned by version and checksum (Maven Central); the build fails if the file differs.
ARG GCS_CONNECTOR_URL=https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/3.1.17/gcs-connector-3.1.17-shaded.jar
ARG GCS_CONNECTOR_SHA256=423b95c346bcd09b257cb18106448d02b8911901f384724985e6be042e03022d
RUN mkdir -p /opt/jars \
    && python -c "import hashlib, sys, urllib.request; url, sha, out = sys.argv[1:]; data = urllib.request.urlopen(url).read(); digest = hashlib.sha256(data).hexdigest(); assert digest == sha, f'checksum mismatch: {digest}'; open(out, 'wb').write(data)" \
       "$GCS_CONNECTOR_URL" "$GCS_CONNECTOR_SHA256" /opt/jars/gcs-connector.jar

# Copy the project into the image
COPY . /app

# Put the project's venv first on PATH so `python` resolves to it
ENV PATH="/app/.venv/bin:$PATH"

# Downloads the Delta jars into the image (no Maven access needed at run time) and checks Spark + Delta
RUN python scripts/smoke_spark.py

ENTRYPOINT ["python"]
