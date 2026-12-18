"""Run once: python create_tables.py  (needs temporary admin permissions, NOT the EC2 role)."""
import boto3

REGION = "ap-south-1"
ddb = boto3.client("dynamodb", region_name=REGION)

TABLES = {
    "Users":        [("email", "HASH")],
    "Stocks":       [("symbol", "HASH")],
    "Portfolio":    [("user_id", "HASH"), ("symbol", "RANGE")],
    "Transactions": [("user_id", "HASH"), ("sk", "RANGE")],
}

for name, keys in TABLES.items():
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": k, "KeyType": t} for k, t in keys],
        AttributeDefinitions=[{"AttributeName": k, "AttributeType": "S"} for k, _ in keys],
        # 4 x 5/5 = 20 RCU/WCU, inside the always-free 25/25
        ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        DeletionProtectionEnabled=True,
    )
    print("created", name)

waiter = ddb.get_waiter("table_exists")
for name in TABLES:
    waiter.wait(TableName=name)

for name in ("Users", "Transactions"):
    ddb.update_continuous_backups(
        TableName=name,
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True},
    )
print("PITR enabled on Users and Transactions")