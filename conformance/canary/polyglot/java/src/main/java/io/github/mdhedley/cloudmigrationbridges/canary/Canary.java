package io.github.mdhedley.cloudmigrationbridges.canary;

import com.azure.core.util.BinaryData;
import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.CosmosDatabase;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobStorageException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.model.CreateKeyRequest;
import software.amazon.awssdk.services.kms.model.DecryptRequest;
import software.amazon.awssdk.services.kms.model.EncryptRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.CreateSecretRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

public final class Canary {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static String pkgVersion(Class<?> cls) {
        Package pkg = cls.getPackage();
        if (pkg != null && pkg.getImplementationVersion() != null) {
            return pkg.getImplementationVersion();
        }
        return "unknown";
    }

    public static void main(String[] args) throws Exception {
        try {
            run();
        } catch (Throwable t) {
            t.printStackTrace(System.err);
            System.err.println(MAPPER.writeValueAsString(Map.of(
                "language", "java",
                "status", "fail",
                "error", String.valueOf(t)
            )));
            System.exit(1);
        }
    }

    private static void run() throws Exception {
        String runId = System.getenv("CANARY_RUN_ID");
        String regionName = System.getenv("AWS_REGION");
        if (regionName == null || regionName.isEmpty()) {
            regionName = "us-east-1";
        }
        Region region = Region.of(regionName);
        StaticCredentialsProvider creds = StaticCredentialsProvider.create(
            AwsBasicCredentials.create(
                System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "test"),
                System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "test")
            )
        );
        Map<String, Boolean> ops = new LinkedHashMap<>();

        // 1-3. DynamoDB
        try (DynamoDbClient ddb = DynamoDbClient.builder()
            .region(region)
            .endpointOverride(URI.create(System.getenv("CANARY_DDB_ENDPOINT")))
            .credentialsProvider(creds)
            .build()) {
            String tblName = "canary-tbl-" + runId;
            ddb.createTable(CreateTableRequest.builder()
                .tableName(tblName)
                .attributeDefinitions(AttributeDefinition.builder()
                    .attributeName("pk")
                    .attributeType(ScalarAttributeType.S)
                    .build())
                .keySchema(KeySchemaElement.builder()
                    .attributeName("pk")
                    .keyType(KeyType.HASH)
                    .build())
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .build());
            ddb.putItem(PutItemRequest.builder()
                .tableName(tblName)
                .item(Map.of(
                    "pk", AttributeValue.fromS("item-" + runId),
                    "payload", AttributeValue.fromS("hello-ddb")
                ))
                .build());
            ops.put("ddb_put_item", true);

            var got = ddb.getItem(GetItemRequest.builder()
                .tableName(tblName)
                .key(Map.of("pk", AttributeValue.fromS("item-" + runId)))
                .build());
            if (!"hello-ddb".equals(got.item().get("payload").s())) {
                throw new IllegalStateException("DDB GetItem payload mismatch");
            }
            ops.put("ddb_get_item", true);

            boolean condFailed = false;
            try {
                ddb.putItem(PutItemRequest.builder()
                    .tableName(tblName)
                    .conditionExpression("attribute_not_exists(pk)")
                    .item(Map.of(
                        "pk", AttributeValue.fromS("item-" + runId),
                        "payload", AttributeValue.fromS("dup")
                    ))
                    .build());
            } catch (ConditionalCheckFailedException expected) {
                condFailed = true;
            }
            if (!condFailed) {
                throw new IllegalStateException("Expected ConditionalCheckFailedException");
            }
            ops.put("ddb_conditional_fail", true);
        }

        // 4-5. SQS
        try (SqsClient sqs = SqsClient.builder()
            .region(region)
            .endpointOverride(URI.create(System.getenv("CANARY_SQS_ENDPOINT")))
            .credentialsProvider(creds)
            .build()) {
            String qUrl = sqs.createQueue(CreateQueueRequest.builder()
                .queueName("canary-q-" + runId)
                .build()).queueUrl();
            var sendResp = sqs.sendMessage(SendMessageRequest.builder()
                .queueUrl(qUrl)
                .messageBody("sqs-" + runId)
                .build());
            if (sendResp.messageId() == null || sendResp.messageId().isEmpty()) {
                throw new IllegalStateException("SQS SendMessage missing messageId");
            }
            ops.put("sqs_send", true);

            var recvResp = sqs.receiveMessage(ReceiveMessageRequest.builder()
                .queueUrl(qUrl)
                .maxNumberOfMessages(1)
                .waitTimeSeconds(1)
                .build());
            if (recvResp.messages().size() != 1 || !("sqs-" + runId).equals(recvResp.messages().get(0).body())) {
                throw new IllegalStateException("SQS ReceiveMessage mismatch");
            }
            sqs.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(qUrl)
                .receiptHandle(recvResp.messages().get(0).receiptHandle())
                .build());
            ops.put("sqs_receive_delete", true);
        }

        // 6. S3
        try (S3Client s3 = S3Client.builder()
            .region(region)
            .endpointOverride(URI.create(System.getenv("CANARY_S3_ENDPOINT")))
            .credentialsProvider(creds)
            .serviceConfiguration(S3Configuration.builder()
                .pathStyleAccessEnabled(true)
                .chunkedEncodingEnabled(false)
                .build())
            .build()) {
            String bucket = "canary-bkt-" + runId;
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
            var putBuf = s3.putObject(
                PutObjectRequest.builder().bucket(bucket).key("buffered.txt").build(),
                RequestBody.fromBytes("buffered-payload".getBytes(StandardCharsets.UTF_8))
            );
            if (putBuf.eTag() == null || putBuf.eTag().isEmpty()) {
                throw new IllegalStateException("S3 buffered PutObject missing ETag");
            }

            byte[] streamPayload = "streaming-checksum-payload-".repeat(64).getBytes(StandardCharsets.UTF_8);
            var putStream = s3.putObject(
                PutObjectRequest.builder()
                    .bucket(bucket)
                    .key("streaming.txt")
                    .checksumAlgorithm(ChecksumAlgorithm.CRC32)
                    .build(),
                RequestBody.fromInputStream(new ByteArrayInputStream(streamPayload), streamPayload.length)
            );
            if (putStream.eTag() == null || putStream.eTag().isEmpty()) {
                throw new IllegalStateException("S3 streaming PutObject missing ETag");
            }

            byte[] gotBytes = s3.getObjectAsBytes(GetObjectRequest.builder()
                .bucket(bucket)
                .key("streaming.txt")
                .build()).asByteArray();
            if (!Arrays.equals(gotBytes, streamPayload)) {
                throw new IllegalStateException("S3 GetObject payload mismatch");
            }
            ops.put("s3_put_get", true);
        }

        // 7. Secrets Manager
        URI secEndpoint = URI.create(System.getenv("CANARY_SECRETS_ENDPOINT"));
        try (SecretsManagerClient sm = SecretsManagerClient.builder()
            .region(region)
            .endpointOverride(secEndpoint)
            .credentialsProvider(creds)
            .build()) {
            String secName = "canary-sec-" + runId;
            sm.createSecret(CreateSecretRequest.builder()
                .name(secName)
                .secretString("super-secret-" + runId)
                .build());
            var secVal = sm.getSecretValue(GetSecretValueRequest.builder().secretId(secName).build());
            if (!("super-secret-" + runId).equals(secVal.secretString())) {
                throw new IllegalStateException("SecretsManager mismatch");
            }
            ops.put("secrets_create_get", true);
        }

        // 8. KMS
        try (KmsClient kms = KmsClient.builder()
            .region(region)
            .endpointOverride(secEndpoint)
            .credentialsProvider(creds)
            .build()) {
            String keyId = kms.createKey(CreateKeyRequest.builder().description("canary-key").build())
                .keyMetadata().keyId();
            byte[] pt = ("kms-plaintext-" + runId).getBytes(StandardCharsets.UTF_8);
            var enc = kms.encrypt(EncryptRequest.builder()
                .keyId(keyId)
                .plaintext(SdkBytes.fromByteArray(pt))
                .build());
            var dec = kms.decrypt(DecryptRequest.builder()
                .keyId(keyId)
                .ciphertextBlob(enc.ciphertextBlob())
                .build());
            if (!Arrays.equals(dec.plaintext().asByteArray(), pt)) {
                throw new IllegalStateException("KMS decrypt mismatch");
            }
            ops.put("kms_encrypt_decrypt", true);
        }

        // 9. Azure Cosmos DB (Gateway)
        String cosmosEp = System.getenv("CANARY_COSMOS_HTTPS_ENDPOINT");
        if (cosmosEp == null || cosmosEp.isEmpty()) {
            cosmosEp = System.getenv("CANARY_COSMOS_ENDPOINT");
        }
        try (CosmosClient cosmos = new CosmosClientBuilder()
            .endpoint(cosmosEp)
            .key(System.getenv("CANARY_COSMOS_KEY"))
            .gatewayMode()
            .endpointDiscoveryEnabled(false)
            .buildClient()) {
            String dbId = "canary_db_" + runId;
            cosmos.createDatabaseIfNotExists(dbId);
            CosmosDatabase db = cosmos.getDatabase(dbId);
            db.createContainerIfNotExists("items", "/pk");
            CosmosContainer container = db.getContainer("items");
            Map<String, Object> doc = Map.of("id", "doc-" + runId, "pk", "tenant-1", "val", 123);
            container.upsertItem(doc, new PartitionKey("tenant-1"), null);

            SqlQuerySpec query = new SqlQuerySpec(
                "SELECT * FROM c WHERE c.pk = @pk",
                List.of(new SqlParameter("@pk", "tenant-1"))
            );
            CosmosQueryRequestOptions qOpts = new CosmosQueryRequestOptions().setPartitionKey(new PartitionKey("tenant-1"));
            boolean found = container.queryItems(query, qOpts, Map.class)
                .stream()
                .anyMatch(item -> ("doc-" + runId).equals(item.get("id")));
            if (!found) {
                throw new IllegalStateException("Cosmos query did not return upserted item");
            }
            ops.put("cosmos_crud_query", true);
        }

        // 10. Azure Service Bus (AMQP)
        String sbConn = System.getenv("CANARY_SB_CONNECTION_STRING");
        String sbQueue = System.getenv("CANARY_SB_QUEUE");
        try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
            .connectionString(sbConn)
            .sender()
            .queueName(sbQueue)
            .buildClient()) {
            sender.sendMessage(new ServiceBusMessage("sb-msg-" + runId));
        }
        try (ServiceBusReceiverClient receiver = new ServiceBusClientBuilder()
            .connectionString(sbConn)
            .receiver()
            .queueName(sbQueue)
            .buildClient()) {
            var batch = receiver.receiveMessages(1, Duration.ofSeconds(5));
            ServiceBusReceivedMessage msg = batch.stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("No ServiceBus message received"));
            if (!msg.getBody().toString().contains("sb-msg-" + runId)) {
                throw new IllegalStateException("ServiceBus payload mismatch");
            }
            receiver.complete(msg);
        }
        ops.put("servicebus_amqp", true);

        // 11. Azure Blob
        BlobServiceClient blobSvc = new BlobServiceClientBuilder()
            .connectionString(System.getenv("CANARY_BLOB_CONNECTION_STRING"))
            .buildClient();
        BlobContainerClient cont = blobSvc.getBlobContainerClient(("canary-blob-" + runId).toLowerCase());
        cont.create();
        BlobClient blob = cont.getBlobClient("hello.txt");
        blob.upload(BinaryData.fromString("hello-azblob"), true);
        String downloaded = blob.downloadContent().toString();
        if (!"hello-azblob".equals(downloaded)) {
            throw new IllegalStateException("Azure Blob download mismatch");
        }
        ops.put("blob_upload_download", true);

        // 12. Azure Error Round-Trip (404)
        BlobClient missing = cont.getBlobClient("does-not-exist.txt");
        boolean got404 = false;
        try {
            missing.downloadContent();
        } catch (BlobStorageException ex) {
            if (ex.getStatusCode() == 404) {
                got404 = true;
            } else {
                throw ex;
            }
        }
        if (!got404) {
            throw new IllegalStateException("Expected 404 BlobStorageException");
        }
        ops.put("azure_error_roundtrip", true);

        Map<String, String> sdkVersions = new LinkedHashMap<>();
        sdkVersions.put("software.amazon.awssdk:dynamodb", pkgVersion(DynamoDbClient.class));
        sdkVersions.put("software.amazon.awssdk:sqs", pkgVersion(SqsClient.class));
        sdkVersions.put("software.amazon.awssdk:s3", pkgVersion(S3Client.class));
        sdkVersions.put("software.amazon.awssdk:secretsmanager", pkgVersion(SecretsManagerClient.class));
        sdkVersions.put("software.amazon.awssdk:kms", pkgVersion(KmsClient.class));
        sdkVersions.put("com.azure:azure-cosmos", pkgVersion(CosmosClient.class));
        sdkVersions.put("com.azure:azure-messaging-servicebus", pkgVersion(ServiceBusClientBuilder.class));
        sdkVersions.put("com.azure:azure-storage-blob", pkgVersion(BlobServiceClient.class));

        System.out.println(MAPPER.writeValueAsString(Map.of(
            "language", "java",
            "status", "pass",
            "operations", ops,
            "sdkVersions", sdkVersions
        )));
    }
}
