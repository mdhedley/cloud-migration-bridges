using System.Diagnostics;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.DataModel;
using Amazon.DynamoDBv2.DocumentModel;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Azure.Cosmos;
using Microsoft.EntityFrameworkCore;

namespace PolyglotFrameworks;

[DynamoDBTable("fw-dotnet-orders")]
public sealed class DdbOrder
{
    [DynamoDBHashKey("pk")]
    public string Pk { get; set; } = string.Empty;

    [DynamoDBRangeKey("sk")]
    public string Sk { get; set; } = string.Empty;

    [DynamoDBProperty("status")]
    public string Status { get; set; } = string.Empty;

    [DynamoDBProperty("ver")]
    public int Ver { get; set; }
}

public class Widget
{
    public string Id { get; set; } = string.Empty;
    public string Tenant { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
}

public sealed class PriorityWidget : Widget
{
    public int Priority { get; set; }
}

public sealed class FrameworksCosmosContext : DbContext
{
    private readonly string _endpoint;
    private readonly string _key;
    private readonly string _dbName;

    public FrameworksCosmosContext(string endpoint, string key, string dbName)
    {
        _endpoint = endpoint;
        _key = key;
        _dbName = dbName;
    }

    public DbSet<Widget> Widgets => Set<Widget>();
    public DbSet<PriorityWidget> PriorityWidgets => Set<PriorityWidget>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.UseCosmos(_endpoint, _key, _dbName, cosmosOptions =>
        {
            cosmosOptions.ConnectionMode(ConnectionMode.Gateway);
        });
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Widget>(b =>
        {
            b.ToContainer("ef_widgets");
            b.HasPartitionKey(w => w.Tenant);
            b.HasKey(w => w.Id);
            b.UseETagConcurrency();
            b.HasDiscriminator<string>("Discriminator")
                .HasValue<Widget>("widget")
                .HasValue<PriorityWidget>("priority");
        });
        modelBuilder.Entity<PriorityWidget>(b =>
        {
            b.HasBaseType<Widget>();
            b.HasPartitionKey(w => w.Tenant);
        });
    }
}

public sealed record TestCaseResult(string name, string status, long durationMs, string? error = null);

public static class Program
{
    public static async Task<int> Main()
    {
        var runId = Environment.GetEnvironmentVariable("FRAMEWORKS_RUN_ID")!;
        var creds = new BasicAWSCredentials(
            Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID") ?? "test",
            Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY") ?? "test");

        var results = new List<TestCaseResult>();

        async Task RunCase(string name, Func<Task> fn)
        {
            var sw = Stopwatch.StartNew();
            try
            {
                await fn();
                sw.Stop();
                Console.Error.WriteLine($"[dotnet-frameworks] PASS {name} ({sw.ElapsedMilliseconds}ms)");
                results.Add(new TestCaseResult(name, "pass", sw.ElapsedMilliseconds));
            }
            catch (Exception ex)
            {
                sw.Stop();
                var err = $"{ex.GetType().FullName}: {ex.Message} | Inner: {ex.InnerException?.Message}";
                Console.Error.WriteLine($"[dotnet-frameworks] FAIL {name} ({sw.ElapsedMilliseconds}ms): {err}");
                results.Add(new TestCaseResult(name, "fail", sw.ElapsedMilliseconds, err));
            }
        }

        await RunCase("dynamodb_context_batch_query_and_optimistic_lock", async () =>
        {
            var ddb = new AmazonDynamoDBClient(creds, new AmazonDynamoDBConfig
            {
                ServiceURL = Environment.GetEnvironmentVariable("FRAMEWORKS_DDB_ENDPOINT")
            });
            var tblName = $"fw-dotnet-orders-{runId}";
            await ddb.CreateTableAsync(new CreateTableRequest
            {
                TableName = tblName,
                AttributeDefinitions = new List<AttributeDefinition>
                {
                    new("pk", ScalarAttributeType.S),
                    new("sk", ScalarAttributeType.S)
                },
                KeySchema = new List<KeySchemaElement>
                {
                    new("pk", KeyType.HASH),
                    new("sk", KeyType.RANGE)
                },
                BillingMode = BillingMode.PAY_PER_REQUEST
            });

            var ctx = new DynamoDBContext(ddb);
            var cfg = new DynamoDBOperationConfig { OverrideTableName = tblName };
            var batch = ctx.CreateBatchWrite<DdbOrder>(cfg);
            batch.AddPutItems(new[]
            {
                new DdbOrder { Pk = "acct#dn", Sk = "ord#1", Status = "NEW", Ver = 1 },
                new DdbOrder { Pk = "acct#dn", Sk = "ord#2", Status = "NEW", Ver = 1 }
            });
            await batch.ExecuteAsync();

            var loaded1 = await ctx.LoadAsync<DdbOrder>("acct#dn", "ord#1", cfg);
            if (loaded1 == null || loaded1.Ver != 1)
            {
                throw new InvalidOperationException($"Unexpected initial DynamoDBContext load: {loaded1?.Ver}");
            }

            var queried = await ctx.FromQueryAsync<DdbOrder>(new QueryOperationConfig
            {
                KeyExpression = new Expression
                {
                    ExpressionStatement = "pk = :pk",
                    ExpressionAttributeValues = new Dictionary<string, DynamoDBEntry>
                    {
                        [":pk"] = "acct#dn"
                    }
                }
            }, cfg).GetRemainingAsync();
            if (queried.Count != 2)
            {
                throw new InvalidOperationException($"Expected 2 queried orders, got {queried.Count}");
            }

            // Conditional PutItem optimistic version check
            await ddb.PutItemAsync(new PutItemRequest
            {
                TableName = tblName,
                Item = new Dictionary<string, AttributeValue>
                {
                    ["pk"] = new("acct#dn"),
                    ["sk"] = new("ord#1"),
                    ["status"] = new("CONFIRMED"),
                    ["ver"] = new() { N = "2" }
                },
                ConditionExpression = "ver = :expected",
                ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                {
                    [":expected"] = new() { N = "1" }
                }
            });

            var gotConflict = false;
            try
            {
                await ddb.PutItemAsync(new PutItemRequest
                {
                    TableName = tblName,
                    Item = new Dictionary<string, AttributeValue>
                    {
                        ["pk"] = new("acct#dn"),
                        ["sk"] = new("ord#1"),
                        ["status"] = new("STALE"),
                        ["ver"] = new() { N = "2" }
                    },
                    ConditionExpression = "ver = :expected",
                    ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                    {
                        [":expected"] = new() { N = "1" }
                    }
                });
            }
            catch (ConditionalCheckFailedException)
            {
                gotConflict = true;
            }
            if (!gotConflict)
            {
                throw new InvalidOperationException("Expected ConditionalCheckFailedException on stale PutItem");
            }
        });

        await RunCase("ef_core_cosmos_discriminator_and_etag_concurrency", async () =>
        {
            var cosmosEndpoint = Environment.GetEnvironmentVariable("FRAMEWORKS_COSMOS_ENDPOINT")!;
            var cosmosKey = Environment.GetEnvironmentVariable("FRAMEWORKS_COSMOS_KEY")!;
            var dbName = $"fw_ef_db_{runId}";

            await using var ctx1 = new FrameworksCosmosContext(cosmosEndpoint, cosmosKey, dbName);
            await ctx1.Database.EnsureCreatedAsync();

            var w = new Widget { Id = $"w-{runId}", Tenant = "t1", Name = "Standard" };
            var pw = new PriorityWidget { Id = $"pw-{runId}", Tenant = "t1", Name = "Urgent", Priority = 10 };
            ctx1.Widgets.Add(w);
            ctx1.PriorityWidgets.Add(pw);
            await ctx1.SaveChangesAsync();

            await using var ctxA = new FrameworksCosmosContext(cosmosEndpoint, cosmosKey, dbName);
            await using var ctxB = new FrameworksCosmosContext(cosmosEndpoint, cosmosKey, dbName);

            // Verify discriminator query returns only PriorityWidget
            var priorityOnly = await ctxA.PriorityWidgets.Where(x => x.Tenant == "t1").ToListAsync();
            if (priorityOnly.Count != 1 || priorityOnly[0].Priority != 10)
            {
                throw new InvalidOperationException($"Discriminator query mismatch: count={priorityOnly.Count}");
            }

            var itemA = await ctxA.Widgets.Where(x => x.Id == w.Id && x.Tenant == "t1").SingleAsync();
            var itemB = await ctxB.Widgets.Where(x => x.Id == w.Id && x.Tenant == "t1").SingleAsync();

            itemA.Name = "UpdatedByA";
            await ctxA.SaveChangesAsync();

            itemB.Name = "StaleByB";
            var gotConcurrency = false;
            try
            {
                await ctxB.SaveChangesAsync();
            }
            catch (DbUpdateConcurrencyException)
            {
                gotConcurrency = true;
            }
            if (!gotConcurrency)
            {
                throw new InvalidOperationException("Expected DbUpdateConcurrencyException on stale _etag save");
            }
        });

        await RunCase("sqs_and_servicebus_peek_lock_abandon_complete", async () =>
        {
            var sqs = new AmazonSQSClient(creds, new AmazonSQSConfig
            {
                ServiceURL = Environment.GetEnvironmentVariable("FRAMEWORKS_SQS_ENDPOINT")
            });
            var cq = await sqs.CreateQueueAsync(new CreateQueueRequest { QueueName = $"fw-dn-q-{runId}" });
            await sqs.SendMessageAsync(new SendMessageRequest { QueueUrl = cq.QueueUrl, MessageBody = $"dn-{runId}" });
            var recv = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = cq.QueueUrl, MaxNumberOfMessages = 1, WaitTimeSeconds = 1 });
            if (recv.Messages.Count != 1)
            {
                throw new InvalidOperationException("SQS receive mismatch");
            }
            await sqs.DeleteMessageAsync(new DeleteMessageRequest { QueueUrl = cq.QueueUrl, ReceiptHandle = recv.Messages[0].ReceiptHandle });

            var sbQueue = Environment.GetEnvironmentVariable("FRAMEWORKS_SB_QUEUE")!;
            await using var sbClient = new ServiceBusClient(Environment.GetEnvironmentVariable("FRAMEWORKS_SB_CONNECTION_STRING"));
            await using var sender = sbClient.CreateSender(sbQueue);
            await sender.SendMessageAsync(new ServiceBusMessage($"dn-sb-{runId}"));
            await using var receiver = sbClient.CreateReceiver(sbQueue);
            var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            if (msg == null || !msg.Body.ToString().Contains($"dn-sb-{runId}"))
            {
                throw new InvalidOperationException("ServiceBus receive mismatch");
            }
            await receiver.AbandonMessageAsync(msg);

            var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            if (redelivered == null || !redelivered.Body.ToString().Contains($"dn-sb-{runId}"))
            {
                throw new InvalidOperationException("ServiceBus redelivered receive mismatch");
            }
            await receiver.CompleteMessageAsync(redelivered);
        });

        await RunCase("strict_semantic_guard_azblob_pageblob_error_origin", async () =>
        {
            var blobSvc = new BlobServiceClient(Environment.GetEnvironmentVariable("FRAMEWORKS_BLOB_CONNECTION_STRING"));
            var contClient = blobSvc.GetBlobContainerClient($"fw-dn-blob-{runId}".ToLowerInvariant());
            await contClient.CreateAsync();

            var pageBlob = contClient.GetPageBlobClient("disk.vhd");
            var gotGuard = false;
            try
            {
                await pageBlob.CreateAsync(2048);
            }
            catch (RequestFailedException ex) when (ex.Status == 400 && ex.ErrorCode == "InvalidBlobType")
            {
                var raw = ex.GetRawResponse();
                if (raw == null || !raw.Headers.TryGetValue("X-Bridge-Error-Origin", out var origin) || origin != "bridge-semantic-strict")
                {
                    throw new InvalidOperationException("Missing or wrong X-Bridge-Error-Origin on PageBlob rejection");
                }
                gotGuard = true;
            }
            if (!gotGuard)
            {
                throw new InvalidOperationException("Expected 400 InvalidBlobType for disabled PageBlob profile");
            }
        });

        var passed = results.Count(r => r.status == "pass");
        var failed = results.Count - passed;
        Console.WriteLine(System.Text.Json.JsonSerializer.Serialize(new
        {
            language = "dotnet",
            status = failed == 0 ? "pass" : "fail",
            passed,
            failed,
            total = results.Count,
            tests = results
        }));
        return failed == 0 ? 0 : 1;
    }
}
