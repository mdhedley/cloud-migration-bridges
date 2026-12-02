import os
import boto3

endpoint = os.environ.get("AWS_ENDPOINT_URL_DYNAMODB", "http://127.0.0.1:8081")
table = os.environ.get("DDB_TABLE", "Orders")
pk = os.environ.get("QUICKSTART_RUN_ID", "qs-py-1")

ddb = boto3.client("dynamodb", endpoint_url=endpoint, region_name="us-east-1",
                   aws_access_key_id="test", aws_secret_access_key="test")
ddb.put_item(TableName=table, Item={"PK": {"S": pk}, "SK": {"S": "v1"}, "msg": {"S": "hello-python"}})
got = ddb.get_item(TableName=table, Key={"PK": {"S": pk}, "SK": {"S": "v1"}})
assert got["Item"]["msg"]["S"] == "hello-python", got
print(f"python-dynamodb: ok ({got['Item']['msg']['S']})")
