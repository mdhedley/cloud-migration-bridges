package dev.gcpbridges.frameworks;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.enhanced.dynamodb.extensions.annotations.DynamoDbVersionAttribute;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbBean;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbPartitionKey;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbSortKey;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GlobalSecondaryIndex;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.Projection;
import software.amazon.awssdk.services.dynamodb.model.ProjectionType;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.PutObjectAclRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

public class FrameworksTest {

    @DynamoDbBean
    public static class OrderRecord {
        private String pk;
        private String sk;
        private String status;
        private Long version;

        @DynamoDbPartitionKey
        public String getPk() {
            return pk;
        }

        public void setPk(String pk) {
            this.pk = pk;
        }

        @DynamoDbSortKey
        public String getSk() {
            return sk;
        }

        public void setSk(String sk) {
            this.sk = sk;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }

        @DynamoDbVersionAttribute
        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    private static String runId() {
        return System.getenv("FRAMEWORKS_RUN_ID");
    }

    private static Region awsRegion() {
        String r = System.getenv("AWS_REGION");
        return Region.of(r == null || r.isEmpty() ? "us-east-1" : r);
    }

    private static StaticCredentialsProvider awsCreds() {
        return StaticCredentialsProvider.create(
            AwsBasicCredentials.create(
                System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "test"),
                System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "test")
            )
        );
    }

    @Test
    void dynamoDbEnhancedClientVersionAttributeOptimisticLocking() {
        String tableName = "fw-java-enh-" + runId();
        try (DynamoDbClient ddb = DynamoDbClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_DDB_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .build()) {

            DynamoDbEnhancedClient enhanced = DynamoDbEnhancedClient.builder()
                .dynamoDbClient(ddb)
                .build();
            DynamoDbTable<OrderRecord> table = enhanced.table(tableName, TableSchema.fromBean(OrderRecord.class));
            table.createTable();

            var desc = ddb.describeTable(DescribeTableRequest.builder().tableName(tableName).build());
            assertEquals(tableName, desc.table().tableName());

            OrderRecord rec = new OrderRecord();
            rec.setPk("acct#1");
            rec.setSk("ord#1");
            rec.setStatus("CREATED");
            table.putItem(rec);

            Key key = Key.builder().partitionValue("acct#1").sortValue("ord#1").build();
            OrderRecord v1 = table.getItem(key);
            assertNotNull(v1);
            assertEquals(1L, v1.getVersion());

            OrderRecord stale = table.getItem(key);
            v1.setStatus("PAID");
            OrderRecord v2 = table.updateItem(v1);
            assertEquals(2L, v2.getVersion());

            stale.setStatus("STALE_OVERWRITE");
            assertThrows(ConditionalCheckFailedException.class, () -> table.updateItem(stale));
        }
    }

    @Test
    void sqsDiscoveryAndS3MultipartOperations() {
        String rid = runId();
        try (SqsClient sqs = SqsClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_SQS_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .build()) {
            String qName = "fw-java-q-" + rid;
            String createdUrl = sqs.createQueue(CreateQueueRequest.builder().queueName(qName).build()).queueUrl();
            String discoveredUrl = sqs.getQueueUrl(GetQueueUrlRequest.builder().queueName(qName).build()).queueUrl();
            assertEquals(createdUrl, discoveredUrl);

            sqs.sendMessage(SendMessageRequest.builder().queueUrl(discoveredUrl).messageBody("java-fw-" + rid).build());
            var recv = sqs.receiveMessage(ReceiveMessageRequest.builder().queueUrl(discoveredUrl).maxNumberOfMessages(1).waitTimeSeconds(1).build());
            assertEquals(1, recv.messages().size());
            assertEquals("java-fw-" + rid, recv.messages().get(0).body());
            sqs.deleteMessage(DeleteMessageRequest.builder().queueUrl(discoveredUrl).receiptHandle(recv.messages().get(0).receiptHandle()).build());
        }

        try (S3Client s3 = S3Client.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_S3_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).chunkedEncodingEnabled(false).build())
            .build()) {
            String bucket = ("fw-java-bkt-" + rid).toLowerCase();
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());

            String key = "multipart.bin";
            String uploadId = s3.createMultipartUpload(CreateMultipartUploadRequest.builder().bucket(bucket).key(key).build()).uploadId();
            byte[] part1 = new byte[5 * 1024 * 1024];
            ArraysFill(part1, (byte) 'A');
            byte[] part2 = "tail-part-data".getBytes(StandardCharsets.UTF_8);

            List<CompletedPart> completedParts = new ArrayList<>();
            var up1 = s3.uploadPart(UploadPartRequest.builder().bucket(bucket).key(key).uploadId(uploadId).partNumber(1).build(), RequestBody.fromBytes(part1));
            completedParts.add(CompletedPart.builder().partNumber(1).eTag(up1.eTag()).build());
            var up2 = s3.uploadPart(UploadPartRequest.builder().bucket(bucket).key(key).uploadId(uploadId).partNumber(2).build(), RequestBody.fromBytes(part2));
            completedParts.add(CompletedPart.builder().partNumber(2).eTag(up2.eTag()).build());

            var done = s3.completeMultipartUpload(CompleteMultipartUploadRequest.builder()
                .bucket(bucket)
                .key(key)
                .uploadId(uploadId)
                .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build())
                .build());
            assertTrue(done.eTag().startsWith("\"") && done.eTag().endsWith("-2\""), "Unexpected multipart ETag: " + done.eTag());

            byte[] downloaded = s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(key).build()).asByteArray();
            assertEquals(part1.length + part2.length, downloaded.length);
            byte[] tail = new byte[part2.length];
            System.arraycopy(downloaded, part1.length, tail, 0, part2.length);
            assertArrayEquals(part2, tail);
        }
    }

    private static void ArraysFill(byte[] arr, byte val) {
        for (int i = 0; i < arr.length; i++) {
            arr[i] = val;
        }
    }

    @Test
    void cosmosAndServiceBusFrameworkOperations() {
        String rid = runId();
        String cosmosEp = System.getenv("FRAMEWORKS_COSMOS_HTTPS_ENDPOINT");
        if (cosmosEp == null || cosmosEp.isEmpty()) {
            cosmosEp = System.getenv("FRAMEWORKS_COSMOS_ENDPOINT");
        }
        try (CosmosClient cosmos = new CosmosClientBuilder()
            .endpoint(cosmosEp)
            .key(System.getenv("FRAMEWORKS_COSMOS_KEY"))
            .gatewayMode()
            .endpointDiscoveryEnabled(false)
            .buildClient()) {
            String dbId = "fw_java_db_" + rid;
            cosmos.createDatabaseIfNotExists(dbId);
            CosmosDatabase db = cosmos.getDatabase(dbId);
            db.createContainerIfNotExists("orders", "/pk");
            CosmosContainer container = db.getContainer("orders");

            container.upsertItem(Map.of("id", "jdoc-" + rid, "pk", "tenant-j", "amount", 55), new PartitionKey("tenant-j"), null);
            SqlQuerySpec spec = new SqlQuerySpec(
                "SELECT * FROM c WHERE c.pk = @pk AND c.amount >= @min",
                List.of(new SqlParameter("@pk", "tenant-j"), new SqlParameter("@min", 50))
            );
            boolean found = container.queryItems(spec, new CosmosQueryRequestOptions().setPartitionKey(new PartitionKey("tenant-j")), Map.class)
                .stream()
                .anyMatch(item -> ("jdoc-" + rid).equals(item.get("id")));
            assertTrue(found);
        }

        String sbConn = System.getenv("FRAMEWORKS_SB_CONNECTION_STRING");
        String sbQueue = System.getenv("FRAMEWORKS_SB_QUEUE");
        try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
            .connectionString(sbConn)
            .sender()
            .queueName(sbQueue)
            .buildClient()) {
            sender.sendMessage(new ServiceBusMessage("java-sb-" + rid));
        }
        try (ServiceBusReceiverClient receiver = new ServiceBusClientBuilder()
            .connectionString(sbConn)
            .receiver()
            .queueName(sbQueue)
            .buildClient()) {
            var batch = receiver.receiveMessages(1, Duration.ofSeconds(5));
            ServiceBusReceivedMessage msg = batch.stream().findFirst().orElse(null);
            if (msg == null) {
                throw new AssertionError("No ServiceBus message received");
            }
            assertTrue(msg.getBody().toString().contains("java-sb-" + rid));
            receiver.abandon(msg);

            var redeliveredBatch = receiver.receiveMessages(1, Duration.ofSeconds(5));
            ServiceBusReceivedMessage redelivered = redeliveredBatch.stream().findFirst().orElse(null);
            assertNotNull(redelivered);
            assertTrue(redelivered.getBody().toString().contains("java-sb-" + rid));
            receiver.complete(redelivered);
        }
    }

    @Test
    void strictSemanticGuardChecksEmitErrorOrigin() {
        String rid = runId();
        try (DynamoDbClient ddb = DynamoDbClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_DDB_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .build()) {
            String tbl = "fw-java-guard-" + rid;
            ddb.createTable(CreateTableRequest.builder()
                .tableName(tbl)
                .attributeDefinitions(
                    AttributeDefinition.builder().attributeName("pk").attributeType(ScalarAttributeType.S).build(),
                    AttributeDefinition.builder().attributeName("gpk").attributeType(ScalarAttributeType.S).build()
                )
                .keySchema(KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build())
                .globalSecondaryIndexes(GlobalSecondaryIndex.builder()
                    .indexName("g1")
                    .keySchema(KeySchemaElement.builder().attributeName("gpk").keyType(KeyType.HASH).build())
                    .projection(Projection.builder().projectionType(ProjectionType.ALL).build())
                    .build())
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .build());

            DynamoDbException ex = assertThrows(DynamoDbException.class, () ->
                ddb.query(QueryRequest.builder()
                    .tableName(tbl)
                    .indexName("g1")
                    .consistentRead(true)
                    .keyConditionExpression("gpk = :v")
                    .expressionAttributeValues(Map.of(":v", AttributeValue.fromS("a")))
                    .build())
            );
            assertEquals(400, ex.statusCode());
            assertEquals("ValidationException", ex.awsErrorDetails().errorCode());
            assertEquals(
                "bridge-semantic-strict",
                ex.awsErrorDetails().sdkHttpResponse().firstMatchingHeader("X-Bridge-Error-Origin").orElse("")
            );
        }

        try (S3Client s3 = S3Client.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_S3_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).chunkedEncodingEnabled(false).build())
            .build()) {
            String bucket = ("fw-java-guard-bkt-" + rid).toLowerCase();
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
            s3.putObject(PutObjectRequest.builder().bucket(bucket).key("doc.txt").build(), RequestBody.fromString("hi"));

            S3Exception s3Ex = assertThrows(S3Exception.class, () ->
                s3.putObjectAcl(PutObjectAclRequest.builder()
                    .bucket(bucket)
                    .key("doc.txt")
                    .acl(ObjectCannedACL.PUBLIC_READ)
                    .build())
            );
            assertEquals(400, s3Ex.statusCode());
            assertEquals("AccessControlListNotSupported", s3Ex.awsErrorDetails().errorCode());
            assertFalse(s3Ex.awsErrorDetails().sdkHttpResponse().firstMatchingHeader("X-Bridge-Error-Origin").isEmpty());
            assertEquals(
                "bridge-semantic-strict",
                s3Ex.awsErrorDetails().sdkHttpResponse().firstMatchingHeader("X-Bridge-Error-Origin").orElse("")
            );
        }
    }
}
