using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Azure.Core;
using Microsoft.Azure.Cosmos;
using Newtonsoft.Json;

var endpoint = Environment.GetEnvironmentVariable("COSMOS_ENDPOINT") ?? "https://127.0.0.1:8082/";
var key = Environment.GetEnvironmentVariable("COSMOS_KEY") ?? "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";
var bearerToken = Environment.GetEnvironmentVariable("COSMOS_BEARER_TOKEN");
var pemPath = Environment.GetEnvironmentVariable("COSMOS_PEM_PATH");
var docId = Environment.GetEnvironmentVariable("QUICKSTART_RUN_ID") ?? "qs-dotnet-1";

var opts = new CosmosClientOptions { ConnectionMode = ConnectionMode.Gateway };
if (!string.IsNullOrEmpty(pemPath))
{
    var caColl = new X509Certificate2Collection();
    caColl.ImportFromPemFile(pemPath);
    var trustedCa = caColl[0];
    opts.HttpClientFactory = () => new HttpClient(new HttpClientHandler
    {
        ServerCertificateCustomValidationCallback = (_, cert, _, errors) =>
        {
            if (errors == SslPolicyErrors.None) return true;
            if (cert == null) return false;
            using var chain = new X509Chain();
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            chain.ChainPolicy.VerificationFlags = X509VerificationFlags.AllowUnknownCertificateAuthority;
            chain.ChainPolicy.ExtraStore.Add(trustedCa);
            return chain.Build(new X509Certificate2(cert)) &&
                   chain.ChainElements[^1].Certificate.Thumbprint == trustedCa.Thumbprint;
        }
    });
}

using var client = !string.IsNullOrEmpty(bearerToken)
    ? new CosmosClient(endpoint, new StaticBearerTokenCredential(bearerToken), opts)
    : new CosmosClient(endpoint, key, opts);
var container = client.GetContainer("shop", "orders");
await container.UpsertItemAsync(new QuickstartDoc(docId, docId, "hello-dotnet"), new PartitionKey(docId));
var iter = container.GetItemQueryIterator<QuickstartDoc>(
    new QueryDefinition("SELECT * FROM c WHERE c.pk = @pk").WithParameter("@pk", docId),
    requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(docId) });
var page = await iter.ReadNextAsync();
if (page.FirstOrDefault()?.Msg != "hello-dotnet") throw new InvalidOperationException("Unexpected Cosmos query result");
Console.WriteLine($"dotnet-cosmos: ok ({page.First().Msg})");

public record QuickstartDoc(
    [property: JsonProperty("id")] string Id,
    [property: JsonProperty("pk")] string Pk,
    [property: JsonProperty("msg")] string Msg);

sealed class StaticBearerTokenCredential(string token) : TokenCredential
{
    public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
        => new(token, DateTimeOffset.UtcNow.AddHours(1));

    public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken)
        => ValueTask.FromResult(new AccessToken(token, DateTimeOffset.UtcNow.AddHours(1)));
}
