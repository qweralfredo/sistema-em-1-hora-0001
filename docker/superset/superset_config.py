# Configuração do Apache Superset para Racing System

import os
from superset.config import *

# Secret key para sessões (em produção, use uma chave mais segura)
SECRET_KEY = os.environ.get('SUPERSET_SECRET_KEY', 'YOUR_OWN_RANDOM_GENERATED_SECRET_KEY')

# Configuração do banco de dados
SQLALCHEMY_DATABASE_URI = os.environ.get('DATABASE_URL', 
    'postgresql://admin:admin123@postgres:5432/racing_db')

# Configuração do Redis para cache
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
REDIS_DB = int(os.environ.get('REDIS_DB', 0))

# Cache configuration
CACHE_CONFIG = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 300,
    'CACHE_KEY_PREFIX': 'superset_',
    'CACHE_REDIS_HOST': REDIS_HOST,
    'CACHE_REDIS_PORT': REDIS_PORT,
    'CACHE_REDIS_DB': REDIS_DB,
}

# Result backend cache
RESULTS_BACKEND = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 86400,
    'CACHE_KEY_PREFIX': 'superset_results_',
    'CACHE_REDIS_HOST': REDIS_HOST,
    'CACHE_REDIS_PORT': REDIS_PORT,
    'CACHE_REDIS_DB': REDIS_DB,
}

# Filter state cache
FILTER_STATE_CACHE_CONFIG = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 86400,
    'CACHE_KEY_PREFIX': 'superset_filter_',
    'CACHE_REDIS_HOST': REDIS_HOST,
    'CACHE_REDIS_PORT': REDIS_PORT,
    'CACHE_REDIS_DB': REDIS_DB,
}

# Explore form data cache
EXPLORE_FORM_DATA_CACHE_CONFIG = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 86400,
    'CACHE_KEY_PREFIX': 'superset_explore_',
    'CACHE_REDIS_HOST': REDIS_HOST,
    'CACHE_REDIS_PORT': REDIS_PORT,
    'CACHE_REDIS_DB': REDIS_DB,
}

# Configurações de segurança
WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = None

# Configurações do Flask-Login
REMEMBER_COOKIE_DURATION = 3600 * 24 * 30  # 30 dias

# Configurações de upload
UPLOAD_FOLDER = '/app/superset_home/uploads/'
IMG_UPLOAD_FOLDER = '/app/superset_home/uploads/'
IMG_UPLOAD_URL = '/static/uploads/'

# Configurações de logging
ENABLE_TIME_ROTATE = True
TIME_ROTATE_LOG_LEVEL = 'INFO'

# Configurações do DuckDB
FEATURE_FLAGS = {
    'DASHBOARD_NATIVE_FILTERS': True,
    'DASHBOARD_CROSS_FILTERS': True,
    'ENABLE_TEMPLATE_PROCESSING': True,
    'THUMBNAILS': True,
    'THUMBNAILS_SQLA_LISTENERS': True,
    'ALERT_REPORTS': False,  # Desabilitado por enquanto
    'EMBEDDED_SUPERSET': True,
}

# Configurações personalizadas para o sistema de corridas
APP_NAME = "Racing Analytics Dashboard"
APP_ICON = "/static/assets/images/racing-icon.png"

# Configuração de cores do tema
THEME_OVERRIDES = {
    'colors': {
        'primary': {
            'base': '#FF4081',  # Rosa racing
            'dark1': '#E91E63',
            'dark2': '#C2185B',
            'light1': '#FF79B0',
            'light2': '#FFB3D1',
            'light3': '#FFCDD2',
            'light4': '#FCE4EC',
            'light5': '#F8BBD9'
        }
    }
}

# Configurações de banco de dados específicas
DATABASE_CONNECTIONS = {
    'postgresql': {
        'engine': 'postgresql',
        'username': 'admin',
        'password': 'admin123',
        'host': 'postgres',
        'port': 5432,
        'database': 'racing_db',
    },
    'duckdb': {
        'engine': 'duckdb',
        'database': '/app/data/analytics.duckdb',
    }
}

# Configurações de performance
SUPERSET_WEBSERVER_TIMEOUT = 60
SUPERSET_WORKERS = 4
SUPERSET_WORKER_CLASS = 'gevent'
SUPERSET_WORKER_CONNECTIONS = 1000
SUPERSET_MAX_REQUESTS = 1000
SUPERSET_MAX_REQUESTS_JITTER = 100

# Configurações de CSV export
CSV_EXPORT = {
    'encoding': 'utf-8',
}

# Configurações de SQL Lab
SQLLAB_ASYNC_TIME_LIMIT_SEC = 300
SQLLAB_TIMEOUT = 300
SQLLAB_DEFAULT_DBID = None

# Desabilitar telemetria
ENABLE_CORS = True
CORS_OPTIONS = {
    'supports_credentials': True,
    'allow_headers': ['*'],
    'resources': ['*'],
    'origins': ['*']
}

# Configurações adicionais para desenvolvimento
if os.environ.get('SUPERSET_ENV') == 'development':
    DEBUG = True
    SQLALCHEMY_ECHO = False