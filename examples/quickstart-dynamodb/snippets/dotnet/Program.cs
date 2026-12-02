using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;

var endpoint = Environment.GetEnvironmentVariable("AWS_ENDPOINT_URL_DYNAMODB") ?? "http://127.0.0.1:8081";
var table = Environment.GetEnvironmentVariable("DDB_TABLE") ?? "Orders";
var pk = Environment.GetEnvironmentVariable("QUICKSTART_RUN_ID") ?? "qs-dotnet-1";
var ak = Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID");
var sk = Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY");
var st = Environment.GetEnvironmentVariable("AWS_SESSION_TOKEN");
AWSCredentials creds = !string.IsNullOrEmpty(st)
    ? new SessionAWSCredentials(
        string.IsNullOrEmpty(ak) ? "test" : ak,
        string.IsNullOrEmpty(sk) ? "test" : sk,
        st)
    : new BasicAWSCredentials(
        string.IsNullOrEmpty(ak) ? "test" : ak,
        string.IsNullOrEmpty(sk) ? "test" : sk);

using var ddb = new AmazonDynamoDBClient(
    creds,
    new AmazonDynamoDBConfig { ServiceURL = endpoint });
await ddb.PutItemAsync(table, new Dictionary<string, AttributeValue>
{
    ["PK"] = new AttributeValue { S = pk },
    ["SK"] = new AttributeValue { S = "v1" },
    ["msg"] = new AttributeValue { S = "hello-dotnet" }
});
var got = await ddb.GetItemAsync(table, new Dictionary<string, AttributeValue>
{
    ["PK"] = new AttributeValue { S = pk },
    ["SK"] = new AttributeValue { S = "v1" }
});
if (got.Item["msg"].S != "hello-dotnet") throw new InvalidOperationException("Unexpected msg");
Console.WriteLine($"dotnet-dynamodb: ok ({got.Item["msg"].S})");
