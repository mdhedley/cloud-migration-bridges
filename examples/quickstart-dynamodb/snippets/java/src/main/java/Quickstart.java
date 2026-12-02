import java.net.URI;
import java.util.Map;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

public final class Quickstart {
    public static void main(String[] args) {
        String endpoint = System.getenv().getOrDefault("AWS_ENDPOINT_URL_DYNAMODB", "http://127.0.0.1:8081");
        String table = System.getenv().getOrDefault("DDB_TABLE", "Orders");
        String pk = System.getenv().getOrDefault("QUICKSTART_RUN_ID", "qs-java-1");
        var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));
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
