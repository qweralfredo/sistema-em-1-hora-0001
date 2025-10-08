# Superset configuration file
import os

# Database configuration
SQLALCHEMY_DATABASE_URI = os.environ.get('DATABASE_URL')

# Redis configuration for caching
REDIS_HOST = 'redis'
REDIS_PORT = 6379
REDIS_DB = 0

class CeleryConfig:
    CELERY_IMPORTS = ('superset.sql_lab', )
    CELERY_ANNOTATIONS = {'tasks.add': {'rate_limit': '10/s'}}
    BROKER_URL = f'redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_DB}'
    CELERY_RESULT_BACKEND = f'redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_DB}'

CELERY_CONFIG = CeleryConfig

# Security
SECRET_KEY = os.environ.get('SUPERSET_SECRET_KEY', 'YOUR_OWN_RANDOM_GENERATED_SECRET_KEY')

# Feature flags
FEATURE_FLAGS = {
    'ENABLE_TEMPLATE_PROCESSING': True,
    'DASHBOARD_NATIVE_FILTERS': True,
    'DYNAMIC_PLUGINS': True,
}

# DuckDB configuration
ALLOWED_EXTRA_CLAUSES = [
    'STORED AS PARQUET',
    'USING DELTA',
    'PARTITIONED BY',
    'CLUSTERED BY',
    'SORTED BY',
    'LOCATION',
]

# Enable CSV upload
CSV_UPLOAD = {
    'ALLOWED_EXTENSIONS': ['csv', 'tsv', 'txt'],
    'CSV_ENABLED': True,
}

# Cache configuration
CACHE_CONFIG = {
    'CACHE_TYPE': 'redis',
    'CACHE_DEFAULT_TIMEOUT': 300,
    'CACHE_KEY_PREFIX': 'superset_',
    'CACHE_REDIS_HOST': REDIS_HOST,
    'CACHE_REDIS_PORT': REDIS_PORT,
    'CACHE_REDIS_DB': 1,
    'CACHE_REDIS_URL': f'redis://{REDIS_HOST}:{REDIS_PORT}/1'
}

DATA_CACHE_CONFIG = CACHE_CONFIG

# Async queries
RESULTS_BACKEND = {
    'backend': 'cache',
    'cache_timeout': 60 * 60 * 24,  # 24 hours
}

# Email configuration (opcional)
SMTP_HOST = 'localhost'
SMTP_STARTTLS = True
SMTP_SSL = False
SMTP_USER = 'admin@example.com'
SMTP_PORT = 587
SMTP_PASSWORD = 'password'
SMTP_MAIL_FROM = 'admin@example.com'

# Language
LANGUAGES = {
    'en': {'flag': 'us', 'name': 'English'},
    'pt': {'flag': 'br', 'name': 'Portuguese'},
}

# Default language
BABEL_DEFAULT_LOCALE = 'pt'
BABEL_DEFAULT_FOLDER = 'superset/translations'

# Custom CSS
CUSTOM_CSS = """
.navbar-brand {
    font-weight: bold;
}
"""