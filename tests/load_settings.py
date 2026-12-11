"""Settings for tests/load.py (not used by pytest)."""

import os
from urllib.parse import urlparse

from tests.settings import *  # noqa: F403

_url = urlparse(
    os.environ.get(
        'BQ_LOAD_POSTGRES', 'postgres://postgres@localhost:5432/b_queue_load'
    )
)
DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.postgresql',
        'NAME': _url.path.lstrip('/'),
        'USER': _url.username,
        'PASSWORD': _url.password,
        'HOST': _url.hostname,
        'PORT': _url.port or 5432,
        'CONN_MAX_AGE': 60,
        'CONN_HEALTH_CHECKS': True,
    }
}

# short heartbeat limits so that killed workers are noticed within seconds
_options = {'HEARTBEAT': 1, 'HEARTBEAT_TIMEOUT': 5}
TASKS = {
    'default': {'BACKEND': 'b_queue.backends.DatabaseBackend', 'OPTIONS': _options},
    'redis': {
        'BACKEND': 'b_queue.backends.RedisBackend',
        'OPTIONS': {
            **_options,
            'URL': os.environ.get('BQ_LOAD_REDIS', 'redis://localhost:6391/0'),
            'PREFIX': 'b_queue_load',
            'ENQUEUE_ON_COMMIT': False,
        },
    },
}

LOGGING = {
    'version': 1,
    'disable_existing_loggers': False,
    'handlers': {'console': {'class': 'logging.StreamHandler'}},
    'loggers': {'b_queue': {'handlers': ['console'], 'level': 'WARNING'}},
}
