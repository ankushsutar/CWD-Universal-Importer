"""Shared runtime settings for native and container deployments."""
import os
from pathlib import Path
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent.parent
CONFIG_ROOT = Path(os.environ.get('CWD_CONFIG_ROOT', ROOT)).resolve()


def settings(root=CONFIG_ROOT):
    # Re-read rather than mutate os.environ: deleted credentials cannot linger.
    return {**os.environ, **dotenv_values(Path(root) / '.env', interpolate=False)}


def destination_host(env):
    if os.environ.get('CWD_CONTAINER') == '1':
        override = env.get('CWD_DOCKER_MYSQL_HOST')
        if override:
            return override
        if env.get('MYSQL_HOST') in ('127.0.0.1', 'localhost', '::1'):
            return 'host.docker.internal'
    return env.get('MYSQL_HOST')
