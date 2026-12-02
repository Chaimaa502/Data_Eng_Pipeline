FROM apache/superset:4.0.2

# Superset does not ship a Trino DBAPI/dialect by default. Install the official
# SQLAlchemy dialect so the "AtlasFlow Trino" connection can be created.
USER root
RUN pip install --no-cache-dir \
    "trino>=0.330" \
    "sqlalchemy-trino>=0.5"
USER superset
