package io.github.mdhedley.cloudmigrationbridges.frameworks;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.cosmos.models.PartitionKey;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusProcessorClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.spring.cloud.service.servicebus.consumer.ServiceBusErrorHandler;
import com.azure.spring.cloud.service.servicebus.consumer.ServiceBusRecordMessageListener;
import com.azure.spring.data.cosmos.core.mapping.Container;
import com.azure.spring.data.cosmos.repository.CosmosRepository;
import com.azure.spring.data.cosmos.repository.config.EnableCosmosRepositories;
import io.awspring.cloud.dynamodb.DynamoDbTableNameResolver;
import io.awspring.cloud.dynamodb.DynamoDbTemplate;
import io.awspring.cloud.s3.S3Template;
import io.awspring.cloud.sqs.annotation.SqsListener;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.data.annotation.Id;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.extensions.annotations.DynamoDbVersionAttribute;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbBean;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbPartitionKey;
import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.DynamoDbSortKey;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryEnhancedRequest;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.CreateSecretRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.ParameterType;
import software.amazon.awssdk.services.ssm.model.PutParameterRequest;

@SpringBootTest(
    classes = SpringFrameworksTest.TestApp.class,
    webEnvironment = SpringBootTest.WebEnvironment.NONE
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class SpringFrameworksTest {

    private static final String RUN_ID = System.getenv("FRAMEWORKS_RUN_ID");
    private static final String DDB_TABLE = "fw-spring-ddb-" + RUN_ID;
    private static final String SQS_QUEUE = "fw-spring-sqs-" + RUN_ID;
    private static final String COSMOS_DB = "fw_spring_cosmos_" + RUN_ID;

    @DynamoDbBean
    public static class SpringOrder {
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

    @Container(containerName = "spring_orders")
    public static class SpringCosmosOrder {
        @Id
        private String id;

        @com.azure.spring.data.cosmos.core.mapping.PartitionKey
        private String tenant;

        private int total;

        public SpringCosmosOrder() {}

        public SpringCosmosOrder(String id, String tenant, int total) {
            this.id = id;
            this.tenant = tenant;
            this.total = total;
        }

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getTenant() {
            return tenant;
        }

        public void setTenant(String tenant) {
            this.tenant = tenant;
        }

        public int getTotal() {
            return total;
        }

        public void setTotal(int total) {
            this.total = total;
        }
    }

    public interface SpringCosmosOrderRepository extends CosmosRepository<SpringCosmosOrder, String> {
        List<SpringCosmosOrder> findByTenant(String tenant);
    }

    public static class SqsCapture {
        final BlockingQueue<String> messages = new LinkedBlockingQueue<>();

        @SqsListener("${frameworks.spring.sqs-queue}")
        public void onMessage(String body) {
            messages.offer(body);
        }
    }

    public static class ServiceBusCapture {
        final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
        final AtomicReference<Throwable> lastError = new AtomicReference<>();
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EnableCosmosRepositories(
        basePackageClasses = SpringCosmosOrderRepository.class,
        considerNestedRepositories = true
    )
    public static class TestApp {

        @Bean
        DynamoDbTableNameResolver dynamoDbTableNameResolver() {
            return new DynamoDbTableNameResolver() {
                @Override
                public <T> String resolve(Class<T> clazz) {
                    if (clazz == SpringOrder.class) {
                        return DDB_TABLE;
                    }
                    return clazz.getSimpleName();
                }
            };
        }

        @Bean
        SqsCapture sqsCapture() {
            return new SqsCapture();
        }

        @Bean
        ServiceBusCapture serviceBusCapture() {
            return new ServiceBusCapture();
        }

        @Bean
        ServiceBusRecordMessageListener serviceBusRecordMessageListener(ServiceBusCapture capture) {
            return context -> {
                context.complete();
                capture.messages.offer(context.getMessage().getBody().toString());
            };
        }

        @Bean
        ServiceBusErrorHandler serviceBusErrorHandler(ServiceBusCapture capture) {
            return context -> capture.lastError.set(context.getException());
        }
    }

    @SpringBootConfiguration
    public static class MinimalConfigImportApp {}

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

    @BeforeAll
    static void seedAwsResourcesForSpringContext() {
        try (DynamoDbClient ddb = DynamoDbClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_DDB_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .build()) {
            ddb.createTable(CreateTableRequest.builder()
                .tableName(DDB_TABLE)
                .attributeDefinitions(
                    AttributeDefinition.builder().attributeName("pk").attributeType(ScalarAttributeType.S).build(),
                    AttributeDefinition.builder().attributeName("sk").attributeType(ScalarAttributeType.S).build()
                )
                .keySchema(
                    KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build(),
                    KeySchemaElement.builder().attributeName("sk").keyType(KeyType.RANGE).build()
                )
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .build());
        }

        try (SqsClient sqs = SqsClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(System.getenv("FRAMEWORKS_SQS_ENDPOINT")))
            .credentialsProvider(awsCreds())
            .build()) {
            sqs.createQueue(CreateQueueRequest.builder().queueName(SQS_QUEUE).build());
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        String cosmosEp = System.getenv("FRAMEWORKS_COSMOS_HTTPS_ENDPOINT");
        if (cosmosEp == null || cosmosEp.isEmpty()) {
            cosmosEp = System.getenv("FRAMEWORKS_COSMOS_ENDPOINT");
        }
        final String resolvedCosmosEp = cosmosEp;
        registry.add("spring.main.banner-mode", () -> "off");
        registry.add("spring.cloud.aws.region.static", () -> awsRegion().id());
        registry.add("spring.cloud.aws.credentials.access-key", () -> System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "test"));
        registry.add("spring.cloud.aws.credentials.secret-key", () -> System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "test"));
        registry.add("spring.cloud.aws.dynamodb.endpoint", () -> System.getenv("FRAMEWORKS_DDB_ENDPOINT"));
        registry.add("spring.cloud.aws.s3.endpoint", () -> System.getenv("FRAMEWORKS_S3_ENDPOINT"));
        registry.add("spring.cloud.aws.s3.path-style-access-enabled", () -> "true");
        registry.add("spring.cloud.aws.sqs.endpoint", () -> System.getenv("FRAMEWORKS_SQS_ENDPOINT"));
        registry.add("frameworks.spring.sqs-queue", () -> SQS_QUEUE);

        registry.add("spring.cloud.azure.cosmos.endpoint", () -> resolvedCosmosEp);
        registry.add("spring.cloud.azure.cosmos.key", () -> System.getenv("FRAMEWORKS_COSMOS_KEY"));
        registry.add("spring.cloud.azure.cosmos.database", () -> COSMOS_DB);
        registry.add("spring.cloud.azure.cosmos.connection-mode", () -> "GATEWAY");
        registry.add("spring.cloud.azure.cosmos.endpoint-discovery-enabled", () -> "false");

        registry.add("spring.cloud.azure.servicebus.connection-string", () -> System.getenv("FRAMEWORKS_SB_CONNECTION_STRING"));
        registry.add("spring.cloud.azure.servicebus.processor.entity-type", () -> "QUEUE");
        registry.add("spring.cloud.azure.servicebus.processor.entity-name", () -> System.getenv("FRAMEWORKS_SB_QUEUE"));
    }

    @Autowired
    private DynamoDbTemplate dynamoDbTemplate;

    @Autowired
    private S3Template s3Template;

    @Autowired
    private SqsTemplate sqsTemplate;

    @Autowired
    private SqsCapture sqsCapture;

    @Autowired
    private SpringCosmosOrderRepository cosmosRepository;

    @Autowired
    private ServiceBusProcessorClient serviceBusProcessorClient;

    @Autowired
    private ServiceBusCapture serviceBusCapture;

    @Test
    void springCloudAwsDynamoDbTemplateS3TemplateAndSqsListener() throws Exception {
        // 1. DynamoDbTemplate put/get/query/optimistic-lock
        SpringOrder order = new SpringOrder();
        order.setPk("spring-acct#1");
        order.setSk("ord#1");
        order.setStatus("PENDING");
        dynamoDbTemplate.save(order);

        SpringOrder loaded = dynamoDbTemplate.load(
            Key.builder().partitionValue("spring-acct#1").sortValue("ord#1").build(),
            SpringOrder.class
        );
        assertNotNull(loaded);
        assertEquals(1L, loaded.getVersion());
        assertEquals("PENDING", loaded.getStatus());

        var queried = dynamoDbTemplate.query(
            QueryEnhancedRequest.builder()
                .queryConditional(QueryConditional.keyEqualTo(Key.builder().partitionValue("spring-acct#1").build()))
                .build(),
            SpringOrder.class
        );
        assertEquals(1, queried.items().stream().toList().size());

        SpringOrder stale = dynamoDbTemplate.load(
            Key.builder().partitionValue("spring-acct#1").sortValue("ord#1").build(),
            SpringOrder.class
        );
        loaded.setStatus("CONFIRMED");
        SpringOrder updated = dynamoDbTemplate.update(loaded);
        assertEquals(2L, updated.getVersion());

        stale.setStatus("STALE");
        assertThrows(ConditionalCheckFailedException.class, () -> dynamoDbTemplate.update(stale));

        // 2. S3Template upload/download with default aws-chunked streaming
        String bucket = ("fw-spring-s3-" + RUN_ID).toLowerCase();
        s3Template.createBucket(bucket);
        byte[] payload = ("spring-s3-aws-chunked-" + RUN_ID).getBytes(StandardCharsets.UTF_8);
        s3Template.upload(bucket, "spring-obj.txt", new ByteArrayInputStream(payload));
        try (var in = s3Template.download(bucket, "spring-obj.txt").getInputStream()) {
            byte[] got = in.readAllBytes();
            assertArrayEquals(payload, got);
        } catch (IOException e) {
            throw new AssertionError(e);
        }

        // 3. SqsTemplate + @SqsListener
        String msgPayload = "spring-sqs-" + RUN_ID;
        sqsTemplate.send(SQS_QUEUE, msgPayload);
        String received = sqsCapture.messages.poll(15, TimeUnit.SECONDS);
        assertEquals(msgPayload, received);
    }

    @Test
    void springCloudAzureCosmosRepositoryAndServiceBusProcessorClient() throws Exception {
        // 1. CosmosRepository save / findById / derived query
        SpringCosmosOrder doc = new SpringCosmosOrder("sc-" + RUN_ID, "spring-tenant", 123);
        cosmosRepository.save(doc);

        var byId = cosmosRepository.findById("sc-" + RUN_ID, new PartitionKey("spring-tenant"));
        assertTrue(byId.isPresent());
        assertEquals(123, byId.get().getTotal());

        List<SpringCosmosOrder> byTenant = cosmosRepository.findByTenant("spring-tenant");
        assertTrue(byTenant.stream().anyMatch(x -> ("sc-" + RUN_ID).equals(x.getId())));

        // 2. ServiceBusProcessorClient auto-configured with ServiceBusRecordMessageListener
        assertNotNull(serviceBusProcessorClient);
        if (!serviceBusProcessorClient.isRunning()) {
            serviceBusProcessorClient.start();
        }
        try {
            String expectedBody = "spring-sb-" + RUN_ID;
            try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
                .connectionString(System.getenv("FRAMEWORKS_SB_CONNECTION_STRING"))
                .sender()
                .queueName(System.getenv("FRAMEWORKS_SB_QUEUE"))
                .buildClient()) {
                sender.sendMessage(new ServiceBusMessage(expectedBody));
            }

            String matched = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                long remMs = Math.max(50, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
                String candidate = serviceBusCapture.messages.poll(remMs, TimeUnit.MILLISECONDS);
                if (candidate != null && candidate.contains(expectedBody)) {
                    matched = candidate;
                    break;
                }
            }
            assertNotNull(matched, "ServiceBusProcessorClient did not deliver expected message; lastError=" + serviceBusCapture.lastError.get());
        } finally {
            serviceBusProcessorClient.stop();
        }
    }

    @Test
    void springCloudAwsSecretsAndParameterStoreConfigImport() {
        String secretsEp = System.getenv("FRAMEWORKS_SECRETS_ENDPOINT");
        assertNotNull(secretsEp, "FRAMEWORKS_SECRETS_ENDPOINT must be set");

        String secretName = "fw-spring-secret-" + RUN_ID;
        String ssmPrefix = "/config/fw-spring-" + RUN_ID + "/";
        try (SecretsManagerClient sm = SecretsManagerClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(secretsEp))
            .credentialsProvider(awsCreds())
            .build()) {
            sm.createSecret(CreateSecretRequest.builder()
                .name(secretName)
                .secretString("{\"fw.secret.greeting\":\"hello-sm-" + RUN_ID + "\"}")
                .build());
        }
        try (SsmClient ssm = SsmClient.builder()
            .region(awsRegion())
            .endpointOverride(URI.create(secretsEp))
            .credentialsProvider(awsCreds())
            .build()) {
            ssm.putParameter(PutParameterRequest.builder()
                .name(ssmPrefix + "fw.ssm.mode")
                .value("from-ssm-" + RUN_ID)
                .type(ParameterType.STRING)
                .overwrite(true)
                .build());
        }

        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(MinimalConfigImportApp.class)
            .web(WebApplicationType.NONE)
            .properties(Map.of(
                "spring.main.banner-mode", "off",
                "spring.cloud.aws.region.static", awsRegion().id(),
                "spring.cloud.aws.credentials.access-key", "test",
                "spring.cloud.aws.credentials.secret-key", "test",
                "spring.cloud.aws.secretsmanager.endpoint", secretsEp,
                "spring.cloud.aws.parameterstore.endpoint", secretsEp,
                "spring.config.import", "aws-secretsmanager:" + secretName + ",aws-parameterstore:" + ssmPrefix
            ))
            .run()) {
            assertEquals("hello-sm-" + RUN_ID, ctx.getEnvironment().getProperty("fw.secret.greeting"));
            assertEquals("from-ssm-" + RUN_ID, ctx.getEnvironment().getProperty("fw.ssm.mode"));
        }
    }
}
