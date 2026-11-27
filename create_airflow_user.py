"""Idempotently create the local Airflow UI administrator."""
import os
from airflow.www.app import cached_app

if __name__ == '__main__':
    app = cached_app()
    with app.app_context():
        security = app.appbuilder.sm
        username = os.environ['AIRFLOW_ADMIN_USER']
        if security.find_user(username=username) is None:
            user = security.add_user(username=username, first_name='Andrii',
                last_name='Zasukha', email='admin@localhost.test',
                role=security.find_role('Admin'), password=os.environ['AIRFLOW_ADMIN_PASSWORD'])
            if user is None:
                raise RuntimeError('Could not create local Airflow administrator')
        print('Local Airflow administrator is ready')
