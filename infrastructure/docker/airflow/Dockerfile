FROM apache/airflow:2.9.3-python3.11

USER airflow

RUN pip install --no-cache-dir \
    "mlflow==3.18.0" \
    "scikit-learn>=1.3" \
    "pandas>=2.0" \
    "numpy>=1.24" \
    "joblib>=1.3" \
    "pandera>=0.20" \
    "xgboost>=2.0" \
    "psycopg2-binary>=2.9" \
    "boto3>=1.34"

ENV PYTHONPATH=/opt/atlasflow/src
