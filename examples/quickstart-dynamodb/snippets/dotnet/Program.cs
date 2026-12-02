using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;

var endpoint = Environment.GetEnvironmentVariable("AWS_ENDPOINT_URL_DYNAMODB") ?? "http://127.0.0.1:8081";
var table = Environment.GetEnvironmentVariable("DDB_TABLE") ?? "Orders";
var pk = Environment.GetEnvironmentVariable("QUICKSTART_RUN_ID") ?? "qs-dotnet-1";

using var ddb = new AmazonDynamoDBClient(
    new BasicAWSCredentials("test", "test"),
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
