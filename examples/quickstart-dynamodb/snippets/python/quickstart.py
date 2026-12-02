import os
import boto3

endpoint = os.environ.get("AWS_ENDPOINT_URL_DYNAMODB", "http://127.0.0.1:8081")
table = os.environ.get("DDB_TABLE", "Orders")
pk = os.environ.get("QUICKSTART_RUN_ID", "qs-py-1")
ak = os.environ.get("AWS_ACCESS_KEY_ID") or "test"
sk = os.environ.get("AWS_SECRET_ACCESS_KEY") or "test"
st = os.environ.get("AWS_SESSION_TOKEN") or None

ddb = boto3.client(
    "dynamodb",
    endpoint_url=endpoint,
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    aws_access_key_id=ak,
    aws_secret_access_key=sk,
    aws_session_token=st,
)
ddb.put_item(
    TableName=table,
    Item={"PK": {"S": pk}, "SK": {"S": "v1"}, "msg": {"S": "hello-python"}},
)
got = ddb.get_item(TableName=table, Key={"PK": {"S": pk}, "SK": {"S": "v1"}})
assert got["Item"]["msg"]["S"] == "hello-python", got
print(f"python-dynamodb: ok ({got['Item']['msg']['S']})")
