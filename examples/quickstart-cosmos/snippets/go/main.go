package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
)

type staticBearerCredential struct {
	token string
}

func (c staticBearerCredential) GetToken(_ context.Context, _ policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{
		Token:     c.token,
		ExpiresOn: time.Now().Add(time.Hour),
	}, nil
}

func main() {
	endpoint := os.Getenv("COSMOS_ENDPOINT")
	if endpoint == "" {
		endpoint = "https://127.0.0.1:8082/"
	}
	key := os.Getenv("COSMOS_KEY")
	if key == "" {
		key = "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
	}
	bearerToken := os.Getenv("COSMOS_BEARER_TOKEN")
	docID := os.Getenv("QUICKSTART_RUN_ID")
	if docID == "" {
		docID = "qs-go-1"
	}
	var clientOpts *azcosmos.ClientOptions
	if pemPath := os.Getenv("COSMOS_PEM_PATH"); pemPath != "" {
		pemBytes, err := os.ReadFile(pemPath)
		if err != nil {
			panic(err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		pool.AppendCertsFromPEM(pemBytes)
		clientOpts = &azcosmos.ClientOptions{
			ClientOptions: azcore.ClientOptions{
				Transport: &http.Client{
					Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}},
				},
			},
		}
	}
	var client *azcosmos.Client
	var err error
	if bearerToken != "" {
		client, err = azcosmos.NewClient(endpoint, staticBearerCredential{token: bearerToken}, clientOpts)
	} else {
		var cred azcosmos.KeyCredential
		cred, err = azcosmos.NewKeyCredential(key)
		if err != nil {
			panic(err)
		}
		client, err = azcosmos.NewClientWithKey(endpoint, cred, clientOpts)
	}
	if err != nil {
		panic(err)
	}
	cont, err := client.NewContainer("shop", "orders")
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	raw, _ := json.Marshal(map[string]any{"id": docID, "pk": docID, "msg": "hello-go"})
	if _, err := cont.UpsertItem(ctx, azcosmos.NewPartitionKeyString(docID), raw, nil); err != nil {
		panic(err)
	}
	pager := cont.NewQueryItemsPager("SELECT * FROM c WHERE c.pk = @pk", azcosmos.NewPartitionKeyString(docID),
		&azcosmos.QueryOptions{QueryParameters: []azcosmos.QueryParameter{{Name: "@pk", Value: docID}}})
	page, err := pager.NextPage(ctx)
	if err != nil || len(page.Items) != 1 {
		panic(fmt.Sprintf("unexpected query result: items=%d err=%v", len(page.Items), err))
	}
	var got map[string]any
	if err := json.Unmarshal(page.Items[0], &got); err != nil || got["msg"] != "hello-go" {
		panic(fmt.Sprintf("unexpected item: %v", got))
	}
	fmt.Printf("go-cosmos: ok (%s)\n", got["msg"])
}
