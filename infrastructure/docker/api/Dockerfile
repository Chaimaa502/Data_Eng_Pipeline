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
RUN pip install ".[ml,api,cli,postgres,streaming]"

# Do NOT copy the root ``atlasflow.py`` launcher into the image: when the
# working directory is /opt/atlasflow, that module shadows the installed
# ``atlasflow`` package and ``python -m atlasflow`` fails with
# "ModuleNotFoundError: No module named 'atlasflow.cli'".
# Put the real package first on the import path instead.
ENV PYTHONPATH=/opt/atlasflow/src

EXPOSE 8100
HEALTHCHECK --interval=30s --timeout=5s --retries=5 \
    CMD curl -fsS http://127.0.0.1:8100/health || exit 1
CMD ["uvicorn", "atlasflow.serving.api.main:app", "--host", "0.0.0.0", "--port", "8100"]
