# Stocker quick start
1. Create tables (once, with admin creds): `python create_tables.py`
2. Create SNS topic `stocker-notifications`; store a random secret in SSM as SecureString `/stocker/SECRET_KEY`.
3. On EC2 (role attached): `python3 -m venv venv && venv/bin/pip install -r requirements.txt`
4. Copy `stocker.service` to `/etc/systemd/system/stocker.service` and `nginx-stocker.conf` to `/etc/nginx/conf.d/stocker.conf`, then
   `systemctl enable --now stocker`, `certbot --nginx -d <your domain>`.
5. Make your first admin by editing the item in Users: set `role` = `admin`.
Local dev (mocked AWS): `python run_local.py`
Local dev (real AWS): `DEV=1 SECRET_KEY=dev SNS_TOPIC_ARN= python app.py` (needs AWS credentials).