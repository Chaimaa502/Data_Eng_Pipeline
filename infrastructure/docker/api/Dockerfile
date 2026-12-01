FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /opt/atlasflow

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md ./
COPY src ./src
COPY atlasflow.py ./
RUN pip install ".[ml,api,cli,postgres,streaming]"

# The root ``atlasflow.py`` launcher shadows the installed package when the
# working directory is /opt/atlasflow. This shim re-points ``atlasflow`` to
# ``src/atlasflow`` so that ``uvicorn atlasflow.serving.api.main:app`` and
# ``python -m atlasflow`` both resolve the real package.
COPY atlasflow ./atlasflow

EXPOSE 8100
HEALTHCHECK --interval=30s --timeout=5s --retries=5 \
    CMD curl -fsS http://127.0.0.1:8100/health || exit 1
CMD ["uvicorn", "atlasflow.serving.api.main:app", "--host", "0.0.0.0", "--port", "8100"]
