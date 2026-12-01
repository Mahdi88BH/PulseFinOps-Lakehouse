"""Superset configuration for the GPU lakehouse (local dev).

Loaded via SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py.
"""
import os

# Metadata DB on the shared Postgres (postgres/superset_meta).
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_SQLALCHEMY_DATABASE_URI"]
SECRET_KEY = os.environ.get(
    "SUPERSET_SECRET_KEY", "dev-superset-secret-change-me"
)

# Embedded dashboards + per-dashboard RBAC.
ENABLE_EMBEDDED_SUPERSET = True
DASHBOARD_RBAC = True
FEATURE_FLAGS = {
    "EMBEDDED_SUPERSET": True,
    "DASHBOARD_RBAC": True,
}

# Unauthenticated visitors inherit Gamma permissions so published dashboards
# load without login (needed for the Streamlit iframes).
AUTH_ROLE_PUBLIC = "Public"
PUBLIC_ROLE_LIKE = "Gamma"

# LOCAL DEV ONLY: disable Talisman so localhost:8501 can iframe the
# dashboards without X-Frame-Options/CSP errors. For a non-local deployment
# replace this with an explicit frame-ancestors allowlist, e.g.:
#   TALISMAN_ENABLED = True
#   TALISMAN_CONFIG = {
#       "content_security_policy": {
#           "frame-ancestors": ["'self'", "http://localhost:8501"],
#       }
#   }
TALISMAN_ENABLED = False

# The dashboards are embedded cross-origin (different port) on localhost.
SESSION_COOKIE_SAMESITE = None
SESSION_COOKIE_SECURE = False
