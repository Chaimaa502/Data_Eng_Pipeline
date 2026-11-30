import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "atlasflow-demo-secret")
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SUPERSET_DATABASE_URI", "sqlite:////app/superset_home/superset.db"
)
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
FEATURE_FLAGS = {"EMBEDDED_SUPERSET": True}
