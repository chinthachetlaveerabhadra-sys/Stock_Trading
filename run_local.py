import os
import boto3
from unittest.mock import patch

# 1. Mock AWS credentials and SSM parameter lookup so app.py runs without AWS
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

# Note: Paste your existing local database / moto setup here if your file uses it
from app import app

if __name__ == "__main__":
    # Binding to 0.0.0.0 exposes the server to your Wi-Fi network and port-forwarding tunnels
    app.run(host="0.0.0.0", port=5000, debug=True)