using System.Net;
using System.Text;
using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.KeyManagementService;
using Amazon.KeyManagementService.Model;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Amazon.SecretsManager;
using Amazon.SecretsManager.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Storage.Blobs;
using Microsoft.Azure.Cosmos;
using Newtonsoft.Json;

namespace PolyglotCanary;

public sealed class CanaryItem
{
    [JsonProperty("id")]
    public string Id { get; set; } = string.Empty;

    [JsonProperty("pk")]
    public string Pk { get; set; } = string.Empty;

    [JsonProperty("val")]
    public int Val { get; set; }
}

public static class Program
{
    public static async Task<int> Main()
    {
        try
        {
            var runId = Environment.GetEnvironmentVariable("CANARY_RUN_ID")!;
            var awsRegion = Environment.GetEnvironmentVariable("AWS_REGION") ?? "us-east-1";
            var creds = new BasicAWSCredentials(
                Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID") ?? "test",
                Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY") ?? "test");
            var ops = new Dictionary<string, bool>();

            // 1-3. DynamoDB
            var ddb = new AmazonDynamoDBClient(creds, new AmazonDynamoDBConfig
            {
                ServiceURL = Environment.GetEnvironmentVariable("CANARY_DDB_ENDPOINT"),
                AuthenticationRegion = awsRegion
            });
            var tblName = $"canary-tbl-{runId}";
            await ddb.CreateTableAsync(new CreateTableRequest
            {
                TableName = tblName,
                AttributeDefinitions = new List<AttributeDefinition>
                {
                    new("pk", ScalarAttributeType.S)
                },
                KeySchema = new List<KeySchemaElement>
                {
                    new("pk", KeyType.HASH)
                },
                BillingMode = BillingMode.PAY_PER_REQUEST
            });
            await ddb.PutItemAsync(new PutItemRequest
            {
                TableName = tblName,
                Item = new Dictionary<string, AttributeValue>
                {
                    ["pk"] = new($"item-{runId}"),
                    ["payload"] = new("hello-ddb")
                }
            });
            ops["ddb_put_item"] = true;

            var got = await ddb.GetItemAsync(new GetItemRequest
            {
                TableName = tblName,
                Key = new Dictionary<string, AttributeValue> { ["pk"] = new($"item-{runId}") }
            });
            if (got.Item == null || !got.Item.TryGetValue("payload", out var payloadAttr) || payloadAttr.S != "hello-ddb")
            {
                throw new InvalidOperationException("DDB GetItem payload mismatch");
            }
            ops["ddb_get_item"] = true;

            var condFailed = false;
            try
            {
                await ddb.PutItemAsync(new PutItemRequest
                {
                    TableName = tblName,
                    ConditionExpression = "attribute_not_exists(pk)",
                    Item = new Dictionary<string, AttributeValue>
                    {
                        ["pk"] = new($"item-{runId}"),
                        ["payload"] = new("dup")
                    }
                });
            }
            catch (ConditionalCheckFailedException)
            {
                condFailed = true;
            }
            if (!condFailed)
            {
                throw new InvalidOperationException("Expected ConditionalCheckFailedException");
            }
            ops["ddb_conditional_fail"] = true;

            // 4-5. SQS
            var sqs = new AmazonSQSClient(creds, new AmazonSQSConfig
            {
                ServiceURL = Environment.GetEnvironmentVariable("CANARY_SQS_ENDPOINT"),
                AuthenticationRegion = awsRegion
            });
            var cq = await sqs.CreateQueueAsync(new CreateQueueRequest { QueueName = $"canary-q-{runId}" });
            var qUrl = cq.QueueUrl;
            var sendResp = await sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = qUrl,
                MessageBody = $"sqs-{runId}"
            });
            if (string.IsNullOrEmpty(sendResp.MessageId))
            {
                throw new InvalidOperationException("SQS SendMessage missing MessageId");
            }
            ops["sqs_send"] = true;

            var recvResp = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = qUrl,
                MaxNumberOfMessages = 1,
                WaitTimeSeconds = 1
            });
            if (recvResp.Messages == null || recvResp.Messages.Count != 1 || recvResp.Messages[0].Body != $"sqs-{runId}")
            {
                throw new InvalidOperationException("SQS ReceiveMessage mismatch");
            }
            await sqs.DeleteMessageAsync(new DeleteMessageRequest
            {
                QueueUrl = qUrl,
                ReceiptHandle = recvResp.Messages[0].ReceiptHandle
            });
            ops["sqs_receive_delete"] = true;

            // 6. S3 buffered + streaming/checksum + GetObject
            var s3 = new AmazonS3Client(creds, new AmazonS3Config
            {
                ServiceURL = Environment.GetEnvironmentVariable("CANARY_S3_ENDPOINT"),
                AuthenticationRegion = awsRegion,
                ForcePathStyle = true
            });
            var bucket = $"canary-bkt-{runId}";
            await s3.PutBucketAsync(new PutBucketRequest { BucketName = bucket });
            var bufPut = await s3.PutObjectAsync(new PutObjectRequest
            {
                BucketName = bucket,
                Key = "buffered.txt",
                ContentBody = "buffered-payload",
                UseChunkEncoding = false
            });
            if (string.IsNullOrEmpty(bufPut.ETag))
            {
                throw new InvalidOperationException("S3 buffered PutObject missing ETag");
            }

            var streamPayload = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("streaming-checksum-payload-", 64)));
            using var stream = new MemoryStream(streamPayload);
            var streamPut = await s3.PutObjectAsync(new PutObjectRequest
            {
                BucketName = bucket,
                Key = "streaming.txt",
                InputStream = stream,
                UseChunkEncoding = false,
                ChecksumAlgorithm = ChecksumAlgorithm.CRC32
            });
            if (string.IsNullOrEmpty(streamPut.ETag))
            {
                throw new InvalidOperationException("S3 streaming PutObject missing ETag");
            }

            using var getObj = await s3.GetObjectAsync(new GetObjectRequest
            {
                BucketName = bucket,
                Key = "streaming.txt"
            });
            using var ms = new MemoryStream();
            await getObj.ResponseStream.CopyToAsync(ms);
            if (!ms.ToArray().SequenceEqual(streamPayload))
            {
                throw new InvalidOperationException("S3 GetObject payload mismatch");
            }
            ops["s3_put_get"] = true;

            // 7. Secrets Manager
            var secEndpoint = Environment.GetEnvironmentVariable("CANARY_SECRETS_ENDPOINT");
            var sm = new AmazonSecretsManagerClient(creds, new AmazonSecretsManagerConfig
            {
                ServiceURL = secEndpoint,
                AuthenticationRegion = awsRegion
            });
            var secName = $"canary-sec-{runId}";
            await sm.CreateSecretAsync(new CreateSecretRequest
            {
                Name = secName,
                SecretString = $"super-secret-{runId}"
            });
            var secVal = await sm.GetSecretValueAsync(new GetSecretValueRequest { SecretId = secName });
            if (secVal.SecretString != $"super-secret-{runId}")
            {
                throw new InvalidOperationException("SecretsManager mismatch");
            }
            ops["secrets_create_get"] = true;

            // 8. KMS
            var kms = new AmazonKeyManagementServiceClient(creds, new AmazonKeyManagementServiceConfig
            {
                ServiceURL = secEndpoint,
                AuthenticationRegion = awsRegion
            });
            var ck = await kms.CreateKeyAsync(new CreateKeyRequest { Description = "canary-key" });
            var keyId = ck.KeyMetadata?.KeyId ?? throw new InvalidOperationException("KMS CreateKey missing KeyId");
            var ptBytes = Encoding.UTF8.GetBytes($"kms-plaintext-{runId}");
            var enc = await kms.EncryptAsync(new EncryptRequest
            {
                KeyId = keyId,
                Plaintext = new MemoryStream(ptBytes)
            });
            var dec = await kms.DecryptAsync(new DecryptRequest
            {
                KeyId = keyId,
                CiphertextBlob = enc.CiphertextBlob
            });
            if (dec.Plaintext == null || !dec.Plaintext.ToArray().SequenceEqual(ptBytes))
            {
                throw new InvalidOperationException("KMS decrypt mismatch");
            }
            ops["kms_encrypt_decrypt"] = true;

            // 9. Azure Cosmos DB (Gateway)
            using var cosmos = new CosmosClient(
                Environment.GetEnvironmentVariable("CANARY_COSMOS_ENDPOINT"),
                Environment.GetEnvironmentVariable("CANARY_COSMOS_KEY"),
                new CosmosClientOptions { ConnectionMode = ConnectionMode.Gateway });
            var dbResp = await cosmos.CreateDatabaseIfNotExistsAsync($"canary_db_{runId}");
            var contResp = await dbResp.Database.CreateContainerIfNotExistsAsync("items", "/pk");
            await contResp.Container.UpsertItemAsync(
                new CanaryItem { Id = $"doc-{runId}", Pk = "tenant-1", Val = 123 },
                new PartitionKey("tenant-1"));

            var queryIter = contResp.Container.GetItemQueryIterator<CanaryItem>(
                new QueryDefinition("SELECT * FROM c WHERE c.pk = @pk").WithParameter("@pk", "tenant-1"),
                requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey("tenant-1") });
            var foundCosmos = false;
            while (queryIter.HasMoreResults)
            {
                var page = await queryIter.ReadNextAsync();
                if (page.Any(x => x.Id == $"doc-{runId}"))
                {
                    foundCosmos = true;
                }
            }
            if (!foundCosmos)
            {
                throw new InvalidOperationException("Cosmos query did not return upserted item");
            }
            ops["cosmos_crud_query"] = true;

            // 10. Azure Service Bus (AMQP)
            var sbQueue = Environment.GetEnvironmentVariable("CANARY_SB_QUEUE")!;
            await using (var sbClient = new ServiceBusClient(Environment.GetEnvironmentVariable("CANARY_SB_CONNECTION_STRING")))
            {
                await using var sender = sbClient.CreateSender(sbQueue);
                await sender.SendMessageAsync(new ServiceBusMessage($"sb-msg-{runId}"));
                await using var receiver = sbClient.CreateReceiver(sbQueue);
                var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                if (msg == null || !msg.Body.ToString().Contains($"sb-msg-{runId}"))
                {
                    throw new InvalidOperationException("ServiceBus receive mismatch");
                }
                await receiver.CompleteMessageAsync(msg);
            }
            ops["servicebus_amqp"] = true;

            // 11. Azure Blob
            var blobSvc = new BlobServiceClient(Environment.GetEnvironmentVariable("CANARY_BLOB_CONNECTION_STRING"));
            var contClient = blobSvc.GetBlobContainerClient($"canary-blob-{runId}".ToLowerInvariant());
            await contClient.CreateAsync();
            var blobClient = contClient.GetBlobClient("hello.txt");
            await blobClient.UploadAsync(BinaryData.FromString("hello-azblob"), overwrite: true);
            var dl = await blobClient.DownloadContentAsync();
            if (dl.Value.Content.ToString() != "hello-azblob")
            {
                throw new InvalidOperationException("Azure Blob download mismatch");
            }
            ops["blob_upload_download"] = true;

            // 12. Azure Error Round-Trip (404)
            var missing = contClient.GetBlobClient("does-not-exist.txt");
            var got404 = false;
            try
            {
                await missing.DownloadContentAsync();
            }
            catch (RequestFailedException ex) when (ex.Status == (int)HttpStatusCode.NotFound)
            {
                got404 = true;
            }
            if (!got404)
            {
                throw new InvalidOperationException("Expected 404 RequestFailedException");
            }
            ops["azure_error_roundtrip"] = true;

            var sdkVersions = new Dictionary<string, string?>
            {
                ["AWSSDK.DynamoDBv2"] = typeof(AmazonDynamoDBClient).Assembly.GetName().Version?.ToString(),
                ["AWSSDK.SQS"] = typeof(AmazonSQSClient).Assembly.GetName().Version?.ToString(),
                ["AWSSDK.S3"] = typeof(AmazonS3Client).Assembly.GetName().Version?.ToString(),
                ["AWSSDK.SecretsManager"] = typeof(AmazonSecretsManagerClient).Assembly.GetName().Version?.ToString(),
                ["AWSSDK.KeyManagementService"] = typeof(AmazonKeyManagementServiceClient).Assembly.GetName().Version?.ToString(),
                ["Microsoft.Azure.Cosmos"] = typeof(CosmosClient).Assembly.GetName().Version?.ToString(),
                ["Azure.Messaging.ServiceBus"] = typeof(ServiceBusClient).Assembly.GetName().Version?.ToString(),
                ["Azure.Storage.Blobs"] = typeof(BlobServiceClient).Assembly.GetName().Version?.ToString(),
            };

            Console.WriteLine(System.Text.Json.JsonSerializer.Serialize(new
            {
                language = "dotnet",
                status = "pass",
                operations = ops,
                sdkVersions
            }));
            return 0;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(System.Text.Json.JsonSerializer.Serialize(new
            {
                language = "dotnet",
                status = "fail",
                error = $"{ex.GetType().FullName}: {ex.Message} | Inner: {ex.InnerException?.Message}"
            }));
            return 1;
        }
    }
}
