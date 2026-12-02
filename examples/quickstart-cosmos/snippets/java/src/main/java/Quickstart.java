import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.SqlParameter;
import com.azure.cosmos.models.SqlQuerySpec;
import java.util.List;
import java.util.Map;

public final class Quickstart {
    public static void main(String[] args) {
        String endpoint = System.getenv().getOrDefault("COSMOS_ENDPOINT", "https://127.0.0.1:8082/");
        String key = System.getenv().getOrDefault("COSMOS_KEY", "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==");
        String docId = System.getenv().getOrDefault("QUICKSTART_RUN_ID", "qs-java-1");
        try (CosmosClient client = new CosmosClientBuilder().endpoint(endpoint).key(key)
                .gatewayMode().endpointDiscoveryEnabled(false).buildClient()) {
            var container = client.getDatabase("shop").getContainer("orders");
            container.upsertItem(Map.of("id", docId, "pk", docId, "msg", "hello-java"), new PartitionKey(docId), null);
            var query = new SqlQuerySpec("SELECT * FROM c WHERE c.pk = @pk", List.of(new SqlParameter("@pk", docId)));
            var opts = new CosmosQueryRequestOptions().setPartitionKey(new PartitionKey(docId));
            var ok = container.queryItems(query, opts, Map.class).stream()
                .anyMatch(item -> "hello-java".equals(item.get("msg")));
            if (!ok) throw new IllegalStateException("Cosmos query did not return item");
            System.out.println("java-cosmos: ok (hello-java)");
        }
    }
}
