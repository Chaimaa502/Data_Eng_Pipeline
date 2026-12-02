FROM apache/airflow:2.9.3-python3.11

USER airflow

# Airflow 2.9 ships pyOpenSSL 24.1, which is incompatible with cryptography 43+
# (``module 'lib' has no attribute 'GEN_EMAIL'``). mlflow 3.18 requires
# cryptography >=43, so upgrade pyOpenSSL to 24.2, the first release compatible
# with cryptography 43, instead of downgrading cryptography.
RUN pip install --no-cache-dir \
    "cryptography>=43,<44" \
    "pyopenssl>=24.2,<25" \
    "cffi<2" \
    "mlflow==3.18.0" \
    "scikit-learn>=1.3,<1.6" \
    "pandas>=2.0,<2.3" \
    "numpy>=1.24,<2.0" \
    "joblib>=1.3,<2" \
    "pandera>=0.20" \
    "xgboost-cpu>=3.0" \
    "psycopg2-binary>=2.9" \
    "boto3>=1.34" \
    "kafka-python>=2.0" \
    "opentelemetry-exporter-otlp-proto-http>=1.45" \
    "opentelemetry-exporter-otlp-proto-grpc>=1.45"

ENV PYTHONPATH=/opt/atlasflow/src
