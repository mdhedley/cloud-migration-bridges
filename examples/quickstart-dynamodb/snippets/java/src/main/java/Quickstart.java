import java.net.URI;
import java.util.Map;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

public final class Quickstart {
    private static String envOrDefault(String name, String fallback) {
        String v = System.getenv(name);
        return (v != null && !v.isEmpty()) ? v : fallback;
    }

    public static void main(String[] args) {
        String endpoint = envOrDefault("AWS_ENDPOINT_URL_DYNAMODB", "http://127.0.0.1:8081");
        String table = envOrDefault("DDB_TABLE", "Orders");
        String pk = envOrDefault("QUICKSTART_RUN_ID", "qs-java-1");
        String ak = envOrDefault("AWS_ACCESS_KEY_ID", "test");
        String sk = envOrDefault("AWS_SECRET_ACCESS_KEY", "test");
        String st = System.getenv("AWS_SESSION_TOKEN");
        AwsCredentialsProvider creds = (st != null && !st.isEmpty())
            ? StaticCredentialsProvider.create(AwsSessionCredentials.create(ak, sk, st))
            : StaticCredentialsProvider.create(AwsBasicCredentials.create(ak, sk));
        try (DynamoDbClient ddb = DynamoDbClient.builder()
            .endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1).credentialsProvider(creds).build()) {
            ddb.putItem(PutItemRequest.builder().tableName(table).item(Map.of(
                "PK", AttributeValue.fromS(pk), "SK", AttributeValue.fromS("v1"), "msg", AttributeValue.fromS("hello-java"))).build());
            var got = ddb.getItem(GetItemRequest.builder().tableName(table)
                .key(Map.of("PK", AttributeValue.fromS(pk), "SK", AttributeValue.fromS("v1"))).build());
            String msg = got.item().get("msg").s();
            if (!"hello-java".equals(msg)) throw new IllegalStateException("Unexpected msg: " + msg);
            System.out.println("java-dynamodb: ok (" + msg + ")");
        }
    }
}
