package bilingualfuzz_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/spanner"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	stage1cosmos "github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	stage2ddb "github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	stage2cosmos "github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
	stage2core "github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	nosqlDDBTable       = "fuzz_ddb"
	nosqlCosmosDB       = "fuzzdb"
	nosqlCosmosColl     = "fuzz_cosmos"
	cosmosWellKnownKey  = "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
	spannerBridgeTable  = "bridge_documents"
	nosqlFloatTolerance = 1e-9
)

type shadowDoc struct {
	Created           bool
	PK                string
	SK                string
	Qty               int64
	Version           int64
	Tags              []string
	NestedK           string
	NestedCount       int64
	HasOldFlag        bool
	NativeVectorScore float64
	NativeAuditTS     time.Time
	NativeExtraMap    map[string]any
}

type nosqlBackendDriver interface {
	Name() string
	IsFirestore() bool
	PutNative(ctx context.Context, coll, docID string, fields map[string]any) error
	GetNative(ctx context.Context, coll, docID string) (map[string]any, error)
	PatchNativeFields(ctx context.Context, coll, docID string, updates map[string]any) error
	Close()
}

type firestoreDriver struct {
	client *firestore.Client
}

func (d *firestoreDriver) Name() string      { return "firestore" }
func (d *firestoreDriver) IsFirestore() bool { return true }
func (d *firestoreDriver) PutNative(ctx context.Context, coll, docID string, fields map[string]any) error {
	_, err := d.client.Collection(coll).Doc(docID).Set(ctx, fields)
	return err
}
func (d *firestoreDriver) GetNative(ctx context.Context, coll, docID string) (map[string]any, error) {
	snap, err := d.client.Collection(coll).Doc(docID).Get(ctx)
	if err != nil {
		return nil, err
	}
	return snap.Data(), nil
}
func (d *firestoreDriver) PatchNativeFields(ctx context.Context, coll, docID string, updates map[string]any) error {
	ups := make([]firestore.Update, 0, len(updates))
	for k, v := range updates {
		ups = append(ups, firestore.Update{Path: k, Value: v})
	}
	_, err := d.client.Collection(coll).Doc(docID).Update(ctx, ups)
	return err
}
func (d *firestoreDriver) Close() { _ = d.client.Close() }

type spannerDriver struct {
	client *spanner.Client
}

func (d *spannerDriver) Name() string      { return "spanner" }
func (d *spannerDriver) IsFirestore() bool { return false }

func normalizeSpannerFieldsForWrite(fields map[string]any) map[string]any {
	out := make(map[string]any, len(fields))
	for k, v := range fields {
		switch tv := v.(type) {
		case time.Time:
			out[k] = tv.UTC().Format(time.RFC3339Nano)
		case map[string]any:
			out[k] = normalizeSpannerFieldsForWrite(tv)
		default:
			out[k] = v
		}
	}
	return out
}

func (d *spannerDriver) PutNative(ctx context.Context, coll, docID string, fields map[string]any) error {
	raw, err := json.Marshal(normalizeSpannerFieldsForWrite(fields))
	if err != nil {
		return err
	}
	var nj spanner.NullJSON
	if err := nj.UnmarshalJSON(raw); err != nil {
		return err
	}
	mut := spanner.InsertOrUpdate(
		spannerBridgeTable,
		[]string{"collection", "doc_id", "fields_json", "update_time", "lsn"},
		[]any{coll, docID, nj, spanner.CommitTimestamp, time.Now().UTC().UnixNano()},
	)
	_, err = d.client.Apply(ctx, []*spanner.Mutation{mut})
	return err
}

func (d *spannerDriver) GetNative(ctx context.Context, coll, docID string) (map[string]any, error) {
	row, err := d.client.Single().ReadRow(ctx, spannerBridgeTable, spanner.Key{coll, docID}, []string{"fields_json"})
	if err != nil {
		return nil, err
	}
	var nj spanner.NullJSON
	if err := row.Columns(&nj); err != nil {
		return nil, err
	}
	if !nj.Valid {
		return map[string]any{}, nil
	}
	m, ok := nj.Value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected JSON object in fields_json, got %T", nj.Value)
	}
	return m, nil
}

func (d *spannerDriver) PatchNativeFields(ctx context.Context, coll, docID string, updates map[string]any) error {
	_, err := d.client.ReadWriteTransaction(ctx, func(tctx context.Context, tx *spanner.ReadWriteTransaction) error {
		row, err := tx.ReadRow(tctx, spannerBridgeTable, spanner.Key{coll, docID}, []string{"fields_json", "lsn"})
		if err != nil {
			return err
		}
		var nj spanner.NullJSON
		var lsn int64
		if err := row.Columns(&nj, &lsn); err != nil {
			return err
		}
		cur := map[string]any{}
		if nj.Valid {
			if m, ok := nj.Value.(map[string]any); ok {
				for k, v := range m {
					cur[k] = v
				}
			}
		}
		for k, v := range normalizeSpannerFieldsForWrite(updates) {
			cur[k] = v
		}
		raw, err := json.Marshal(cur)
		if err != nil {
			return err
		}
		var nextNJ spanner.NullJSON
		if err := nextNJ.UnmarshalJSON(raw); err != nil {
			return err
		}
		return tx.BufferWrite([]*spanner.Mutation{
			spanner.Update(
				spannerBridgeTable,
				[]string{"collection", "doc_id", "fields_json", "update_time", "lsn"},
				[]any{coll, docID, nextNJ, spanner.CommitTimestamp, lsn + 1},
			),
		})
	})
	return err
}

func (d *spannerDriver) Close() { d.client.Close() }

// spannerStage2DDBBackend adapts Stage 2 sdks/go/awsdynamodb to Spanner bridge_documents.
type spannerStage2DDBBackend struct {
	client *spanner.Client
}

func (b *spannerStage2DDBBackend) Get(ctx context.Context, collection, id string) (map[string]any, error) {
	row, err := b.client.Single().ReadRow(ctx, spannerBridgeTable, spanner.Key{collection, id}, []string{"fields_json"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound || status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var nj spanner.NullJSON
	if err := row.Columns(&nj); err != nil {
		return nil, err
	}
	if !nj.Valid {
		return nil, nil
	}
	m, _ := nj.Value.(map[string]any)
	return m, nil
}

func (b *spannerStage2DDBBackend) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	raw, err := json.Marshal(normalizeSpannerFieldsForWrite(fields))
	if err != nil {
		return err
	}
	var nj spanner.NullJSON
	if err := nj.UnmarshalJSON(raw); err != nil {
		return err
	}
	_, err = b.client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(
			spannerBridgeTable,
			[]string{"collection", "doc_id", "fields_json", "update_time", "lsn"},
			[]any{collection, id, nj, spanner.CommitTimestamp, time.Now().UTC().UnixNano()},
		),
	})
	return err
}

func (b *spannerStage2DDBBackend) Delete(ctx context.Context, collection, id string) error {
	_, err := b.client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(spannerBridgeTable, spanner.Key{collection, id}),
	})
	return err
}

// spannerStage2CosmosBackend adapts Stage 2 sdks/go/azcosmos to Spanner bridge_documents.
type spannerStage2CosmosBackend struct {
	client *spanner.Client
}

func (b *spannerStage2CosmosBackend) Get(ctx context.Context, collection, id string) (*stage2cosmos.StoredDoc, error) {
	row, err := b.client.Single().ReadRow(ctx, spannerBridgeTable, spanner.Key{collection, id}, []string{"fields_json", "update_time"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound || status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var nj spanner.NullJSON
	var upd time.Time
	if err := row.Columns(&nj, &upd); err != nil {
		return nil, err
	}
	m, _ := nj.Value.(map[string]any)
	return &stage2cosmos.StoredDoc{ID: id, Fields: m, UpdateTimeNs: upd.UTC().UnixNano()}, nil
}

func (b *spannerStage2CosmosBackend) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	raw, err := json.Marshal(normalizeSpannerFieldsForWrite(fields))
	if err != nil {
		return err
	}
	var nj spanner.NullJSON
	if err := nj.UnmarshalJSON(raw); err != nil {
		return err
	}
	_, err = b.client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(
			spannerBridgeTable,
			[]string{"collection", "doc_id", "fields_json", "update_time", "lsn"},
			[]any{collection, id, nj, spanner.CommitTimestamp, time.Now().UTC().UnixNano()},
		),
	})
	return err
}

func (b *spannerStage2CosmosBackend) Delete(ctx context.Context, collection, id string) error {
	_, err := b.client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(spannerBridgeTable, spanner.Key{collection, id}),
	})
	return err
}

func (b *spannerStage2CosmosBackend) List(ctx context.Context, collection string) ([]stage2cosmos.StoredDoc, error) {
	stmt := spanner.Statement{
		SQL:    "SELECT doc_id, fields_json, update_time FROM bridge_documents WHERE collection = @coll",
		Params: map[string]any{"coll": collection},
	}
	it := b.client.Single().Query(ctx, stmt)
	defer it.Stop()
	var out []stage2cosmos.StoredDoc
	for {
		row, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, err
		}
		var docID string
		var nj spanner.NullJSON
		var upd time.Time
		if err := row.Columns(&docID, &nj, &upd); err != nil {
			return nil, err
		}
		m, _ := nj.Value.(map[string]any)
		out = append(out, stage2cosmos.StoredDoc{ID: docID, Fields: m, UpdateTimeNs: upd.UTC().UnixNano()})
	}
	return out, nil
}

func (b *spannerStage2CosmosBackend) RunTx(ctx context.Context, fn func(context.Context, stage2cosmos.TxBackend) error) error {
	_, err := b.client.ReadWriteTransaction(ctx, func(tctx context.Context, tx *spanner.ReadWriteTransaction) error {
		return fn(tctx, &spannerStage2CosmosTx{tx: tx})
	})
	return err
}

type spannerStage2CosmosTx struct {
	tx *spanner.ReadWriteTransaction
}

func (t *spannerStage2CosmosTx) Get(ctx context.Context, collection, id string) (*stage2cosmos.StoredDoc, error) {
	row, err := t.tx.ReadRow(ctx, spannerBridgeTable, spanner.Key{collection, id}, []string{"fields_json", "update_time"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound || status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var nj spanner.NullJSON
	var upd time.Time
	if err := row.Columns(&nj, &upd); err != nil {
		return nil, err
	}
	m, _ := nj.Value.(map[string]any)
	return &stage2cosmos.StoredDoc{ID: id, Fields: m, UpdateTimeNs: upd.UTC().UnixNano()}, nil
}

func (t *spannerStage2CosmosTx) Set(_ context.Context, collection, id string, fields map[string]any) error {
	raw, err := json.Marshal(normalizeSpannerFieldsForWrite(fields))
	if err != nil {
		return err
	}
	var nj spanner.NullJSON
	if err := nj.UnmarshalJSON(raw); err != nil {
		return err
	}
	return t.tx.BufferWrite([]*spanner.Mutation{
		spanner.InsertOrUpdate(
			spannerBridgeTable,
			[]string{"collection", "doc_id", "fields_json", "update_time", "lsn"},
			[]any{collection, id, nj, spanner.CommitTimestamp, time.Now().UTC().UnixNano()},
		),
	})
}

func (t *spannerStage2CosmosTx) Delete(_ context.Context, collection, id string) error {
	return t.tx.BufferWrite([]*spanner.Mutation{
		spanner.Delete(spannerBridgeTable, spanner.Key{collection, id}),
	})
}

func TestBilingualNoSQLFuzz(t *testing.T) {
	requireEmulators(t, envFirestoreEmulator, envSpannerEmulator)

	t.Run("firestore", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		proj := projectIDFromEnv()
		fsHost := stripURLScheme(os.Getenv(envFirestoreEmulator))
		_ = os.Setenv(envFirestoreEmulator, fsHost)
		fsClient, err := firestore.NewClientWithDatabase(ctx, proj, "(default)", option.WithoutAuthentication())
		if err != nil {
			t.Fatalf("firestore.NewClientWithDatabase: %v", err)
		}
		drv := &firestoreDriver{client: fsClient}
		defer drv.Close()

		s2ddb, err := stage2ddb.NewClient(ctx, stage2ddb.Options{
			ProjectID:       proj,
			FirestoreClient: fsClient,
			SchemaMode:      stage2core.BilingualNative,
		})
		if err != nil {
			t.Fatalf("stage2ddb.NewClient: %v", err)
		}
		defer s2ddb.Close()

		s2cos, err := stage2cosmos.NewClient(ctx, stage2cosmos.ClientOptions{
			ProjectID:       proj,
			FirestoreClient: fsClient,
			SchemaMode:      stage2core.BilingualNative,
		})
		if err != nil {
			t.Fatalf("stage2cosmos.NewClient: %v", err)
		}
		defer s2cos.Close()

		runNoSQLPingPongSuite(t, ctx, drv, "FIRESTORE_ENTERPRISE", false, s2ddb, s2cos)
	})

	t.Run("spanner", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		proj := projectIDFromEnv()
		spHost := stripURLScheme(os.Getenv(envSpannerEmulator))
		_ = os.Setenv(envSpannerEmulator, spHost)
		ensureSpannerSchema(ctx, t, proj, spannerInstanceID, spannerDatabaseID)

		dsn := fmt.Sprintf("projects/%s/instances/%s/databases/%s", proj, spannerInstanceID, spannerDatabaseID)
		spClient, err := spanner.NewClient(ctx, dsn,
			option.WithEndpoint(spHost),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
		if err != nil {
			t.Fatalf("spanner.NewClient: %v", err)
		}
		drv := &spannerDriver{client: spClient}
		defer drv.Close()

		s2ddb, err := stage2ddb.NewClient(ctx, stage2ddb.Options{
			ProjectID:  proj,
			Backend:    &spannerStage2DDBBackend{client: spClient},
			SchemaMode: stage2core.BilingualNative,
		})
		if err != nil {
			t.Fatalf("stage2ddb.NewClient(spanner): %v", err)
		}

		s2cos, err := stage2cosmos.NewClient(ctx, stage2cosmos.ClientOptions{
			ProjectID:  proj,
			Backend:    &spannerStage2CosmosBackend{client: spClient},
			SchemaMode: stage2core.BilingualNative,
		})
		if err != nil {
			t.Fatalf("stage2cosmos.NewClient(spanner): %v", err)
		}

		runNoSQLPingPongSuite(t, ctx, drv, "SPANNER", true, s2ddb, s2cos)
	})
}

func runNoSQLPingPongSuite(
	t *testing.T,
	ctx context.Context,
	drv nosqlBackendDriver,
	backendProfile string,
	spannerMulti bool,
	s2ddb *stage2ddb.Client,
	s2cos *stage2cosmos.Client,
) {
	t.Helper()

	ddbTablesJSON, _ := json.Marshal([]map[string]any{
		{
			"name": nosqlDDBTable,
			"pk":   map[string]string{"name": "PK", "type": "S"},
			"sk":   map[string]string{"name": "SK", "type": "S"},
			"gsis": map[string]any{
				"GSI1": map[string]any{
					"name":           "GSI1",
					"isGsi":          true,
					"pk":             map[string]string{"name": "GSI1PK", "type": "S"},
					"sk":             map[string]string{"name": "GSI1SK", "type": "S"},
					"projectionType": "ALL",
				},
			},
		},
	})
	cosmosCatalogJSON, _ := json.Marshal(map[string]any{
		"databases": map[string]any{
			nosqlCosmosDB: map[string]any{
				"containers": map[string]any{
					nosqlCosmosColl: map[string]any{
						"partitionKeyPaths": []string{"/pk"},
					},
				},
			},
		},
	})

	ddbBridge := startBridge(t, bridgeSpec{
		CmdName:             "aws-dynamodb",
		SpannerMultiBackend: spannerMulti,
		BackendProfile:      backendProfile,
		ExtraEnv: map[string]string{
			"BRIDGE_DDB_TABLES_JSON": string(ddbTablesJSON),
			"SPANNER_INSTANCE_ID":    spannerInstanceID,
			"SPANNER_DATABASE_ID":    spannerDatabaseID,
			"FIRESTORE_DATABASE_ID":  "(default)",
		},
	})
	cosmosBridge := startBridge(t, bridgeSpec{
		CmdName:             "azure-cosmos-nosql",
		SpannerMultiBackend: spannerMulti,
		BackendProfile:      backendProfile,
		ExtraEnv: map[string]string{
			"BRIDGE_COSMOS_CATALOG_JSON": string(cosmosCatalogJSON),
			"SPANNER_INSTANCE_ID":        spannerInstanceID,
			"SPANNER_DATABASE_ID":        spannerDatabaseID,
			"FIRESTORE_DATABASE_ID":      "(default)",
		},
	})

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		t.Fatalf("awsconfig.LoadDefaultConfig: %v", err)
	}
	ddbClient := dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(ddbBridge.Endpoint)
	})

	cosmosCred, err := stage1cosmos.NewKeyCredential(cosmosWellKnownKey)
	if err != nil {
		t.Fatalf("stage1cosmos.NewKeyCredential: %v", err)
	}
	cosmosClient, err := stage1cosmos.NewClientWithKey(cosmosBridge.Endpoint, cosmosCred, nil)
	if err != nil {
		t.Fatalf("stage1cosmos.NewClientWithKey: %v", err)
	}
	cosmosContainer, err := cosmosClient.NewContainer(nosqlCosmosDB, nosqlCosmosColl)
	if err != nil {
		t.Fatalf("cosmosClient.NewContainer: %v", err)
	}
	s2CosContainer := s2cos.Database(nosqlCosmosDB).Container(nosqlCosmosColl)

	runSuffix := strconv.FormatInt(time.Now().UTC().UnixNano(), 36)

	for _, seed := range selectedSeeds() {
		rng := rand.New(rand.NewSource(seed))
		ddbShadow := &shadowDoc{
			PK: fmt.Sprintf("pk-%s-s%d", runSuffix, seed),
			SK: fmt.Sprintf("sk-%s-s%d", runSuffix, seed),
		}
		cosmosShadow := &shadowDoc{
			PK: fmt.Sprintf("cpk-%s-s%d", runSuffix, seed),
			SK: fmt.Sprintf("cid-%s-s%d", runSuffix, seed),
		}

		for step := 0; step < stepsPerSeed; step++ {
			var action string
			if !ddbShadow.Created || !cosmosShadow.Created {
				action = "Stage3_InsertNative"
			} else {
				switch rng.Intn(6) {
				case 0:
					action = "Stage3_InsertNative"
				case 1:
					action = "Stage1_GetAndQuery"
				case 2:
					action = "Stage1_PartialMutate"
				case 3:
					action = "Stage3_NativeFieldPatch"
				case 4:
					action = "Stage2_ReadAndMutate"
				case 5:
					action = "StaleConcurrencyCheck"
				}
			}

			trace := fmt.Sprintf("backend=%s -seed=%d step=%d action=%s", drv.Name(), seed, step, action)

			switch action {
			case "Stage3_InsertNative":
				initShadow(rng, ddbShadow)
				ddbFields := map[string]any{
					"PK":                  ddbShadow.PK,
					"SK":                  ddbShadow.SK,
					"pk":                  ddbShadow.PK,
					"sk":                  ddbShadow.SK,
					"qty":                 ddbShadow.Qty,
					"version":             ddbShadow.Version,
					"tags":                append([]string(nil), ddbShadow.Tags...),
					"nested":              map[string]any{"k": ddbShadow.NestedK, "count": ddbShadow.NestedCount},
					"old_flag":            "legacy",
					"native_vector_score": ddbShadow.NativeVectorScore,
					"native_audit_ts":     ddbShadow.NativeAuditTS,
					"native_extra_map":    cloneAnyMap(ddbShadow.NativeExtraMap),
				}
				if err := drv.PutNative(ctx, nosqlDDBTable, ddbShadow.PK+"#~#"+ddbShadow.SK, ddbFields); err != nil {
					t.Fatalf("[%s] Stage3_InsertNative(ddb): %v", trace, err)
				}

				initShadow(rng, cosmosShadow)
				cosFields := map[string]any{
					"id":                  cosmosShadow.SK,
					"pk":                  cosmosShadow.PK,
					"sk":                  cosmosShadow.SK,
					"qty":                 cosmosShadow.Qty,
					"version":             cosmosShadow.Version,
					"tags":                append([]string(nil), cosmosShadow.Tags...),
					"nested":              map[string]any{"k": cosmosShadow.NestedK, "count": cosmosShadow.NestedCount},
					"old_flag":            "legacy",
					"native_vector_score": cosmosShadow.NativeVectorScore,
					"native_audit_ts":     cosmosShadow.NativeAuditTS,
					"native_extra_map":    cloneAnyMap(cosmosShadow.NativeExtraMap),
				}
				if err := drv.PutNative(ctx, nosqlCosmosColl, cosmosShadow.PK+"#~#"+cosmosShadow.SK, cosFields); err != nil {
					t.Fatalf("[%s] Stage3_InsertNative(cosmos): %v", trace, err)
				}

			case "Stage1_GetAndQuery":
				// B-2: Stage 1 DynamoDB GetItem + Query with ProjectionExpression
				getOut, err := ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
					TableName: aws.String(nosqlDDBTable),
					Key: map[string]ddbtypes.AttributeValue{
						"PK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.PK},
						"SK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.SK},
					},
				})
				if err != nil {
					t.Fatalf("[%s] B-2 DDB GetItem failed: %v", trace, err)
				}
				if len(getOut.Item) == 0 {
					t.Fatalf("[%s] B-2 DDB GetItem returned empty item", trace)
				}
				assertDDBItemMatchesShadow(t, trace, getOut.Item, ddbShadow)

				qOut, err := ddbClient.Query(ctx, &dynamodb.QueryInput{
					TableName:              aws.String(nosqlDDBTable),
					KeyConditionExpression: aws.String("PK = :pk"),
					ProjectionExpression:   aws.String("PK, SK, qty, nested"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
						":pk": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.PK},
					},
				})
				if err != nil {
					t.Fatalf("[%s] B-2 DDB Query failed: %v", trace, err)
				}
				if len(qOut.Items) != 1 {
					t.Fatalf("[%s] B-2 DDB Query returned %d items, want 1", trace, len(qOut.Items))
				}

				// B-2: Stage 1 Cosmos ReadItem + QueryItems
				pkKey := stage1cosmos.NewPartitionKeyString(cosmosShadow.PK)
				readResp, err := cosmosContainer.ReadItem(ctx, pkKey, cosmosShadow.SK, nil)
				if err != nil {
					t.Fatalf("[%s] B-2 Cosmos ReadItem failed: %v", trace, err)
				}
				var cosDoc map[string]any
				if err := json.Unmarshal(readResp.Value, &cosDoc); err != nil {
					t.Fatalf("[%s] Cosmos ReadItem JSON decode: %v", trace, err)
				}
				assertCosmosDocMatchesShadow(t, trace, cosDoc, cosmosShadow)

				pager := cosmosContainer.NewQueryItemsPager(
					"SELECT c.id, c.pk, c.qty, c.nested FROM c WHERE c.pk = @pk",
					pkKey,
					&stage1cosmos.QueryOptions{
						QueryParameters: []stage1cosmos.QueryParameter{{Name: "@pk", Value: cosmosShadow.PK}},
					},
				)
				var qCount int
				for pager.More() {
					page, qerr := pager.NextPage(ctx)
					if qerr != nil {
						t.Fatalf("[%s] B-2 Cosmos QueryItems failed: %v", trace, qerr)
					}
					qCount += len(page.Items)
				}
				if qCount != 1 {
					t.Fatalf("[%s] B-2 Cosmos QueryItems returned %d items, want 1", trace, qCount)
				}

			case "Stage1_PartialMutate":
				delta := int64(rng.Intn(7) + 1)
				nextNestedK := fmt.Sprintf("s1-%d-%d", step, rng.Intn(1000))

				if _, err := ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String(nosqlDDBTable),
					Key: map[string]ddbtypes.AttributeValue{
						"PK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.PK},
						"SK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.SK},
					},
					UpdateExpression: aws.String("SET qty = qty + :d, #v = #v + :one, nested.#k = :nv REMOVE old_flag"),
					ExpressionAttributeNames: map[string]string{
						"#v": "version",
						"#k": "k",
					},
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
						":d":   &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
						":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
						":nv":  &ddbtypes.AttributeValueMemberS{Value: nextNestedK},
					},
				}); err != nil {
					t.Fatalf("[%s] Stage1_PartialMutate(ddb) UpdateItem: %v", trace, err)
				}
				ddbShadow.Qty += delta
				ddbShadow.Version++
				ddbShadow.NestedK = nextNestedK
				ddbShadow.HasOldFlag = false

				var ops stage1cosmos.PatchOperations
				ops.AppendIncrement("/qty", delta)
				ops.AppendIncrement("/version", 1)
				ops.AppendSet("/nested/k", nextNestedK)
				if _, err := cosmosContainer.PatchItem(ctx, stage1cosmos.NewPartitionKeyString(cosmosShadow.PK), cosmosShadow.SK, ops, nil); err != nil {
					t.Fatalf("[%s] Stage1_PartialMutate(cosmos) PatchItem: %v", trace, err)
				}
				cosmosShadow.Qty += delta
				cosmosShadow.Version++
				cosmosShadow.NestedK = nextNestedK

			case "Stage3_NativeFieldPatch":
				for _, target := range []struct {
					coll string
					sh   *shadowDoc
				}{
					{nosqlDDBTable, ddbShadow},
					{nosqlCosmosColl, cosmosShadow},
				} {
					nextScore := math.Round((0.5+rng.Float64()*0.5)*1e6) / 1e6
					nextTS := time.Now().UTC().Truncate(time.Microsecond)
					nextMap := map[string]any{
						"source": "stage3-patch",
						"rev":    int64(step + 1),
					}
					if err := drv.PatchNativeFields(ctx, target.coll, target.sh.PK+"#~#"+target.sh.SK, map[string]any{
						"native_vector_score": nextScore,
						"native_audit_ts":     nextTS,
						"native_extra_map":    cloneAnyMap(nextMap),
					}); err != nil {
						t.Fatalf("[%s] Stage3_NativeFieldPatch(%s): %v", trace, target.coll, err)
					}
					target.sh.NativeVectorScore = nextScore
					target.sh.NativeAuditTS = nextTS
					target.sh.NativeExtraMap = nextMap
				}

			case "Stage2_ReadAndMutate":
				// Stage 2 awsdynamodb Read (B-2) + native update
				s2Item, err := s2ddb.GetItem(ctx, nosqlDDBTable, stage2ddb.Item{
					"PK": stage2ddb.StringAV(ddbShadow.PK),
					"SK": stage2ddb.StringAV(ddbShadow.SK),
				})
				if err != nil {
					t.Fatalf("[%s] Stage2 awsdynamodb GetItem: %v", trace, err)
				}
				if s2Item == nil || s2Item["qty"].N == nil || *s2Item["qty"].N != strconv.FormatInt(ddbShadow.Qty, 10) {
					t.Fatalf("[%s] B-2 Stage2 awsdynamodb qty mismatch: got %+v, want %d", trace, s2Item["qty"], ddbShadow.Qty)
				}
				delta := int64(rng.Intn(5) + 1)
				nextNestedK := fmt.Sprintf("s2-%d-%d", step, rng.Intn(1000))
				if err := drv.PatchNativeFields(ctx, nosqlDDBTable, ddbShadow.PK+"#~#"+ddbShadow.SK, map[string]any{
					"qty":     ddbShadow.Qty + delta,
					"version": ddbShadow.Version + 1,
					"nested":  map[string]any{"k": nextNestedK, "count": ddbShadow.NestedCount},
				}); err != nil {
					t.Fatalf("[%s] Stage2 DDB mutate: %v", trace, err)
				}
				ddbShadow.Qty += delta
				ddbShadow.Version++
				ddbShadow.NestedK = nextNestedK

				// Stage 2 azcosmos ReadItem + QueryItems + PatchItem
				s2Doc, err := s2CosContainer.ReadItem(ctx, cosmosShadow.PK, cosmosShadow.SK)
				if err != nil {
					t.Fatalf("[%s] B-2 Stage2 azcosmos ReadItem: %v", trace, err)
				}
				assertCosmosDocMatchesShadow(t, trace+"(stage2)", s2Doc, cosmosShadow)

				s2Query, err := s2CosContainer.QueryItems(
					ctx,
					"SELECT c.id, c.pk, c.qty FROM c WHERE c.pk = @pk",
					map[string]any{"@pk": cosmosShadow.PK},
					cosmosShadow.PK,
				)
				if err != nil || len(s2Query) != 1 {
					t.Fatalf("[%s] B-2 Stage2 azcosmos QueryItems: len=%d err=%v", trace, len(s2Query), err)
				}

				if _, err := s2CosContainer.PatchItem(ctx, cosmosShadow.PK, cosmosShadow.SK, []stage2cosmos.PatchOp{
					{Op: "incr", Path: "/qty", Value: delta},
					{Op: "incr", Path: "/version", Value: int64(1)},
					{Op: "set", Path: "/nested/k", Value: nextNestedK},
				}, "", ""); err != nil {
					t.Fatalf("[%s] Stage2 azcosmos PatchItem: %v", trace, err)
				}
				cosmosShadow.Qty += delta
				cosmosShadow.Version++
				cosmosShadow.NestedK = nextNestedK

			case "StaleConcurrencyCheck":
				// B-3a: DynamoDB stale version conditional write after Stage 3 native version bump
				staleVer := ddbShadow.Version
				if err := drv.PatchNativeFields(ctx, nosqlDDBTable, ddbShadow.PK+"#~#"+ddbShadow.SK, map[string]any{
					"version": staleVer + 1,
				}); err != nil {
					t.Fatalf("[%s] Stage3 DDB version bump: %v", trace, err)
				}
				ddbShadow.Version = staleVer + 1

				_, err := ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String(nosqlDDBTable),
					Key: map[string]ddbtypes.AttributeValue{
						"PK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.PK},
						"SK": &ddbtypes.AttributeValueMemberS{Value: ddbShadow.SK},
					},
					UpdateExpression:    aws.String("SET qty = qty + :one"),
					ConditionExpression: aws.String("version = :expected"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
						":one":      &ddbtypes.AttributeValueMemberN{Value: "1"},
						":expected": &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(staleVer, 10)},
					},
				})
				var ccf *ddbtypes.ConditionalCheckFailedException
				if !errors.As(err, &ccf) && (err == nil || !strings.Contains(err.Error(), "ConditionalCheckFailedException")) {
					t.Fatalf("[%s] B-3 DDB stale conditional write MUST fail with ConditionalCheckFailedException, got: %v", trace, err)
				}

				// B-3b: Cosmos stale ETag conditional write after Stage 3 native mutation
				pkKey := stage1cosmos.NewPartitionKeyString(cosmosShadow.PK)
				readResp, err := cosmosContainer.ReadItem(ctx, pkKey, cosmosShadow.SK, nil)
				if err != nil {
					t.Fatalf("[%s] Cosmos ReadItem for ETag capture: %v", trace, err)
				}
				capturedETag := readResp.ETag

				// Guarantee distinct commit timestamp across Stage 1 -> Stage 3 writes.
				time.Sleep(2 * time.Millisecond)
				nextScore := math.Round((0.5+rng.Float64()*0.5)*1e6) / 1e6
				if err := drv.PatchNativeFields(ctx, nosqlCosmosColl, cosmosShadow.PK+"#~#"+cosmosShadow.SK, map[string]any{
					"native_vector_score": nextScore,
				}); err != nil {
					t.Fatalf("[%s] Stage3 Cosmos native patch: %v", trace, err)
				}
				cosmosShadow.NativeVectorScore = nextScore

				var staleOps stage1cosmos.PatchOperations
				staleOps.AppendIncrement("/qty", 1)
				_, err = cosmosContainer.PatchItem(ctx, pkKey, cosmosShadow.SK, staleOps, &stage1cosmos.ItemOptions{
					IfMatchEtag: (*azcore.ETag)(&capturedETag),
				})
				var respErr *azcore.ResponseError
				if !errors.As(err, &respErr) || respErr.StatusCode != http.StatusPreconditionFailed {
					t.Fatalf("[%s] B-3 Cosmos stale If-Match MUST fail with 412 PreconditionFailed, got: %v", trace, err)
				}
			}

			// Mandatory B-1 invariant check after EVERY step directly against native GCP storage.
			verifyNativeInvariants(t, ctx, trace+"(ddb)", drv, nosqlDDBTable, ddbShadow)
			verifyNativeInvariants(t, ctx, trace+"(cosmos)", drv, nosqlCosmosColl, cosmosShadow)
		}
	}
}

func initShadow(rng *rand.Rand, s *shadowDoc) {
	s.Created = true
	s.Qty = int64(10 + rng.Intn(90))
	s.Version = 1
	s.Tags = []string{"alpha", fmt.Sprintf("t%d", rng.Intn(50))}
	s.NestedK = fmt.Sprintf("init-%d", rng.Intn(100))
	s.NestedCount = int64(1 + rng.Intn(10))
	s.HasOldFlag = true
	s.NativeVectorScore = math.Round((0.1+rng.Float64()*0.9)*1e6) / 1e6
	s.NativeAuditTS = time.Now().UTC().Truncate(time.Microsecond)
	s.NativeExtraMap = map[string]any{
		"source": "stage3-init",
		"rev":    int64(1),
	}
}

func cloneAnyMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func verifyNativeInvariants(t *testing.T, ctx context.Context, trace string, drv nosqlBackendDriver, coll string, sh *shadowDoc) {
	t.Helper()
	raw, err := drv.GetNative(ctx, coll, sh.PK+"#~#"+sh.SK)
	if err != nil {
		t.Fatalf("[%s] B-1 native readback failed: %v", trace, err)
	}

	// B-1: native_vector_score
	rawScore, ok := raw["native_vector_score"]
	if !ok {
		t.Fatalf("[%s] B-1 native_vector_score was clobbered/deleted", trace)
	}
	gotScore, ok := asFloat64(rawScore)
	if !ok || math.Abs(gotScore-sh.NativeVectorScore) > nosqlFloatTolerance {
		t.Fatalf("[%s] B-1 native_vector_score mismatch: got %v (%T), want %v", trace, rawScore, rawScore, sh.NativeVectorScore)
	}

	// B-1: native_audit_ts (Firestore must preserve time.Time type; Spanner JSON preserves RFC3339Nano)
	rawTS, ok := raw["native_audit_ts"]
	if !ok {
		t.Fatalf("[%s] B-1 native_audit_ts was clobbered/deleted", trace)
	}
	if drv.IsFirestore() {
		ts, ok := rawTS.(time.Time)
		if !ok {
			t.Fatalf("[%s] B-1 native_audit_ts lost Firestore Timestamp type: got %T (%v)", trace, rawTS, rawTS)
		}
		if !ts.UTC().Equal(sh.NativeAuditTS.UTC()) {
			t.Fatalf("[%s] B-1 native_audit_ts value mismatch: got %s, want %s", trace, ts.UTC(), sh.NativeAuditTS.UTC())
		}
	} else {
		switch tv := rawTS.(type) {
		case time.Time:
			if !tv.UTC().Equal(sh.NativeAuditTS.UTC()) {
				t.Fatalf("[%s] B-1 native_audit_ts value mismatch: got %s, want %s", trace, tv.UTC(), sh.NativeAuditTS.UTC())
			}
		case string:
			parsed, perr := time.Parse(time.RFC3339Nano, tv)
			if perr != nil || !parsed.UTC().Equal(sh.NativeAuditTS.UTC()) {
				t.Fatalf("[%s] B-1 native_audit_ts string mismatch/corrupted: got %q (parseErr=%v), want %s", trace, tv, perr, sh.NativeAuditTS.UTC().Format(time.RFC3339Nano))
			}
		default:
			t.Fatalf("[%s] B-1 native_audit_ts unexpected type %T (%v)", trace, rawTS, rawTS)
		}
	}

	// B-1: native_extra_map
	rawExtra, ok := raw["native_extra_map"].(map[string]any)
	if !ok {
		t.Fatalf("[%s] B-1 native_extra_map missing or wrong type: %T (%v)", trace, raw["native_extra_map"], raw["native_extra_map"])
	}
	if rawExtra["source"] != sh.NativeExtraMap["source"] {
		t.Fatalf("[%s] B-1 native_extra_map[source] mismatch: got %v, want %v", trace, rawExtra["source"], sh.NativeExtraMap["source"])
	}
	gotRev, ok := asInt64(rawExtra["rev"])
	wantRev, _ := asInt64(sh.NativeExtraMap["rev"])
	if !ok || gotRev != wantRev {
		t.Fatalf("[%s] B-1 native_extra_map[rev] mismatch: got %v (%T), want %d", trace, rawExtra["rev"], rawExtra["rev"], wantRev)
	}

	// Bridged attributes consistency
	gotQty, ok := asInt64(raw["qty"])
	if !ok || gotQty != sh.Qty {
		t.Fatalf("[%s] bridged qty mismatch: got %v (%T), want %d", trace, raw["qty"], raw["qty"], sh.Qty)
	}
	gotVer, ok := asInt64(raw["version"])
	if !ok || gotVer != sh.Version {
		t.Fatalf("[%s] bridged version mismatch: got %v (%T), want %d", trace, raw["version"], raw["version"], sh.Version)
	}
	if nested, ok := raw["nested"].(map[string]any); !ok || nested["k"] != sh.NestedK {
		t.Fatalf("[%s] bridged nested.k mismatch: got %v, want %q", trace, raw["nested"], sh.NestedK)
	}
	if !sh.HasOldFlag {
		if _, stillPresent := raw["old_flag"]; stillPresent {
			t.Fatalf("[%s] old_flag should have been removed", trace)
		}
	}
}

func assertDDBItemMatchesShadow(t *testing.T, trace string, item map[string]ddbtypes.AttributeValue, sh *shadowDoc) {
	t.Helper()
	qtyMem, ok := item["qty"].(*ddbtypes.AttributeValueMemberN)
	if !ok || qtyMem.Value != strconv.FormatInt(sh.Qty, 10) {
		t.Fatalf("[%s] B-2 DDB qty mismatch: got %+v, want %d", trace, item["qty"], sh.Qty)
	}
	verMem, ok := item["version"].(*ddbtypes.AttributeValueMemberN)
	if !ok || verMem.Value != strconv.FormatInt(sh.Version, 10) {
		t.Fatalf("[%s] B-2 DDB version mismatch: got %+v, want %d", trace, item["version"], sh.Version)
	}
	nestMem, ok := item["nested"].(*ddbtypes.AttributeValueMemberM)
	if !ok {
		t.Fatalf("[%s] B-2 DDB nested missing/wrong type: %+v", trace, item["nested"])
	}
	kMem, ok := nestMem.Value["k"].(*ddbtypes.AttributeValueMemberS)
	if !ok || kMem.Value != sh.NestedK {
		t.Fatalf("[%s] B-2 DDB nested.k mismatch: got %+v, want %q", trace, nestMem.Value["k"], sh.NestedK)
	}
}

func assertCosmosDocMatchesShadow(t *testing.T, trace string, doc map[string]any, sh *shadowDoc) {
	t.Helper()
	gotQty, ok := asInt64(doc["qty"])
	if !ok || gotQty != sh.Qty {
		t.Fatalf("[%s] B-2 Cosmos qty mismatch: got %v (%T), want %d", trace, doc["qty"], doc["qty"], sh.Qty)
	}
	gotVer, ok := asInt64(doc["version"])
	if !ok || gotVer != sh.Version {
		t.Fatalf("[%s] B-2 Cosmos version mismatch: got %v (%T), want %d", trace, doc["version"], doc["version"], sh.Version)
	}
	if nested, ok := doc["nested"].(map[string]any); !ok || nested["k"] != sh.NestedK {
		t.Fatalf("[%s] B-2 Cosmos nested.k mismatch: got %v, want %q", trace, doc["nested"], sh.NestedK)
	}
}

func asInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int64:
		return tv, true
	case float64:
		if math.Trunc(tv) == tv {
			return int64(tv), true
		}
		return 0, false
	case json.Number:
		i, err := tv.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func asFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case float64:
		return tv, true
	case int64:
		return float64(tv), true
	case int:
		return float64(tv), true
	case json.Number:
		f, err := tv.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
