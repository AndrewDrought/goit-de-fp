"""Generate local-only credentials without overwriting an existing .env."""
import base64
import os
import secrets
from pathlib import Path

if __name__ == '__main__':
    path = Path('.env')
    values = {
        'MYSQL_USER': 'student',
        'MYSQL_PASSWORD': secrets.token_hex(16),
        'MYSQL_ROOT_PASSWORD': secrets.token_hex(16),
        'POSTGRES_PASSWORD': secrets.token_hex(16),
        'AIRFLOW_ADMIN_USER': 'admin',
        'AIRFLOW_ADMIN_PASSWORD': secrets.token_hex(16),
        'AIRFLOW_SECRET_KEY': secrets.token_hex(32),
        'AIRFLOW_FERNET_KEY': base64.urlsafe_b64encode(os.urandom(32)).decode(),
    }
    try:
        with path.open('x', encoding='utf-8') as f:
            f.write(''.join(f'{key}={value}\n' for key, value in values.items()))
        path.chmod(0o600)
        print('Created .env with local credentials. Airflow login is stored there.')
    except FileExistsError:
        print('Existing .env preserved.')
