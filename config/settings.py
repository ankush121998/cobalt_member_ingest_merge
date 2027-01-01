from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict
from urllib.parse import parse_qs, urlparse

from django.core.exceptions import ImproperlyConfigured
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _parse_database_config() -> Dict[str, Any]:
    """PostgreSQL is used in both local development and production."""
    database_url = os.getenv("DATABASE_URL", "").strip()
    if database_url:
        parsed = urlparse(database_url)
        if parsed.scheme not in ("postgres", "postgresql"):
            raise ValueError(
                "Only PostgreSQL is supported (DATABASE_URL must start with postgresql://)."
            )
        query_params = parse_qs(parsed.query)
        options: Dict[str, Any] = {}
        for opt_key in ("sslmode", "sslrootcert", "sslcert", "sslkey", "connect_timeout"):
            vals = query_params.get(opt_key)
            if vals and vals[0]:
                options[opt_key] = vals[0]
        return {
            "ENGINE": "django.db.backends.postgresql",
            "NAME": parsed.path.lstrip("/") or "cobalt_member_ingest",
            "USER": parsed.username or "postgres",
            "PASSWORD": parsed.password or "",
            "HOST": parsed.hostname or "127.0.0.1",
            "PORT": str(parsed.port or 5432),
            "CONN_MAX_AGE": int(os.getenv("DB_CONN_MAX_AGE", "60")),
            **({"OPTIONS": options} if options else {}),
        }

    return {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.getenv("DB_NAME", "cobalt_member_ingest"),
        "USER": os.getenv("DB_USER", "postgres"),
        "PASSWORD": os.getenv("DB_PASSWORD", "postgres"),
        "HOST": os.getenv("DB_HOST", "127.0.0.1"),
        "PORT": os.getenv("DB_PORT", "5432"),
        "CONN_MAX_AGE": int(os.getenv("DB_CONN_MAX_AGE", "60")),
    }


def _parse_tenant_api_keys() -> Dict[str, Dict[str, str]]:
    raw = os.getenv("TENANT_API_KEYS", "").strip()
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("TENANT_API_KEYS must be a JSON object.")
    return parsed


DEBUG = _env_bool("DJANGO_DEBUG", default=False)
_secret_key = os.getenv("DJANGO_SECRET_KEY", "").strip()
if not _secret_key:
    if DEBUG:
        _secret_key = "dev-insecure-local-only-key"
    else:
        raise ImproperlyConfigured(
            "DJANGO_SECRET_KEY must be set when DJANGO_DEBUG is false."
        )
SECRET_KEY = _secret_key
ALLOWED_HOSTS = [
    h.strip() for h in os.getenv("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1").split(",") if h.strip()
]

INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "rest_framework",
    "ingest.apps.IngestConfig",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.middleware.common.CommonMiddleware",
]

ROOT_URLCONF = "config.urls"
WSGI_APPLICATION = "config.wsgi.application"

TEMPLATES = []

DATABASES = {"default": _parse_database_config()}

LANGUAGE_CODE = "en-us"
TIME_ZONE = "UTC"
USE_I18N = False
USE_TZ = True

DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
STATIC_URL = "/static/"
APPEND_SLASH = False

# Disable DRF browsable API so responses stay pure JSON with no accidental browser console PHI exposure.
REST_FRAMEWORK = {
    "DEFAULT_AUTHENTICATION_CLASSES": [
        "ingest.authentication.TenantTokenAuthentication",
    ],
    "DEFAULT_PERMISSION_CLASSES": [
        "rest_framework.permissions.IsAuthenticated",
    ],
    "DEFAULT_RENDERER_CLASSES": [
        "rest_framework.renderers.JSONRenderer",
    ],
    "DEFAULT_PARSER_CLASSES": [
        "rest_framework.parsers.JSONParser",
    ],
    "UNAUTHENTICATED_USER": None,
}

# Auth & upstream Orchard settings
TENANT_API_KEYS = _parse_tenant_api_keys()
ORCHARD_BASE_URL = os.getenv("ORCHARD_BASE_URL", "https://orchard.example.invalid")
ORCHARD_API_TOKEN = os.getenv("ORCHARD_API_TOKEN", "")
ORCHARD_RATE_LIMIT_RPS = float(os.getenv("ORCHARD_RATE_LIMIT_RPS", "3.0"))
ORCHARD_MAX_RETRIES = int(os.getenv("ORCHARD_MAX_RETRIES", "4"))
ORCHARD_TIMEOUT_SECONDS = float(os.getenv("ORCHARD_TIMEOUT_SECONDS", "15.0"))
ORCHARD_METADATA_COOLDOWN_SECONDS = int(os.getenv("ORCHARD_METADATA_COOLDOWN_SECONDS", "900"))
INGEST_CIRCUIT_BREAKER_RATIO = float(os.getenv("INGEST_CIRCUIT_BREAKER_RATIO", "0.5"))
INGEST_CIRCUIT_BREAKER_MIN_RECORDS = int(os.getenv("INGEST_CIRCUIT_BREAKER_MIN_RECORDS", "10"))
INGEST_ALLOWED_DATA_DIRS = [
    (BASE_DIR / name.strip()).resolve()
    for name in os.getenv("INGEST_ALLOWED_DATA_DIRS", "sample_data,real_data,data").split(",")
    if name.strip()
]
AUDIT_RETENTION_YEARS = int(os.getenv("AUDIT_RETENTION_YEARS", "6"))

# Redacted structured server-side logging only (never log PHI payloads or URLs containing PHI).
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "json": {
            "()": "ingest.logging_utils.RedactedJSONFormatter",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "json",
        },
    },
    "root": {
        "handlers": ["console"],
        "level": os.getenv("LOG_LEVEL", "INFO"),
    },
    "loggers": {
        "django.request": {
            "handlers": ["console"],
            "level": "WARNING",
            "propagate": False,
        },
    },
}
