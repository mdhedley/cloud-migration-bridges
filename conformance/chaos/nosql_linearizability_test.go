package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/mdhedley/cloud-migration-bridges/conformance/chaos/history"
)

const (
	nosqlAccountsCount   = 20
	nosqlInitialBalance  = int64(1000)
	nosqlWorkers         = 50
	nosqlTotalOps        = 1000
	nosqlAbortRate       = "0.10"
	nosqlUnavailableRate = "0.05"
)

func nosqlAccountIDs() []string {
	ids := make([]string, nosqlAccountsCount)
	for i := 0; i < nosqlAccountsCount; i++ {
		ids[i] = fmt.Sprintf("acct-%02d", i)
	}
	return ids
}

func ddbPartitionForAccount(idx int) string {
	// 4 partitions across 20 accounts -> exercises both single-partition (i%4 == j%4)
	// and cross-partition (i%4 != j%4) TransactWriteItems transfers.
	return fmt.Sprintf("part-%d", idx%4)
}

func ddbKeyForAccount(idx int) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: ddbPartitionForAccount(idx)},
		"SK": &ddbtypes.AttributeValueMemberS{Value: fmt.Sprintf("acct-%02d", idx)},
	}
}

func TestNoSQLLinearizability_Firestore(t *testing.T) {
	emu := requireEmulators(t, "FIRESTORE_EMULATOR_HOST")
	binDir := t.TempDir()
	ddbBin := buildBridgeBinary(t, binDir, "aws-dynamodb", false)
	cosmosBin := buildBridgeBinary(t, binDir, "azure-cosmos-nosql", false)

	extraEnv := map[string]string{
		"BACKEND_PROFILE":                     "firestore",
		"FIRESTORE_EMULATOR_HOST":             emu["FIRESTORE_EMULATOR_HOST"],
		"BRIDGE_NOSQL_CHAOS_ABORT_RATE":       nosqlAbortRate,
		"BRIDGE_NOSQL_CHAOS_UNAVAILABLE_RATE": nosqlUnavailableRate,
	}

	t.Run("DynamoDB", func(t *testing.T) {
		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "aws-dynamodb",
			BinaryPath: ddbBin,
			ExtraEnv:   extraEnv,
		})
		runDDBLinearizability(t, rb.BaseURL(), "firestore")
	})

	t.Run("Cosmos", func(t *testing.T) {
		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "azure-cosmos-nosql",
			BinaryPath: cosmosBin,
			ExtraEnv:   extraEnv,
		})
		runCosmosLinearizability(t, rb.BaseURL(), "firestore")
	})
}

func TestNoSQLLinearizability_Spanner(t *testing.T) {
	emu := requireEmulators(t, "SPANNER_EMULATOR_HOST")
	ensureSpannerBootstrap(t, emu["SPANNER_EMULATOR_HOST"], gcpProjectID())

	binDir := t.TempDir()
	ddbBin := buildBridgeBinary(t, binDir, "aws-dynamodb", true)
	cosmosBin := buildBridgeBinary(t, binDir, "azure-cosmos-nosql", true)

	extraEnv := map[string]string{
		"BACKEND_PROFILE":                     "spanner",
		"SPANNER_EMULATOR_HOST":               emu["SPANNER_EMULATOR_HOST"],
		"BRIDGE_NOSQL_CHAOS_ABORT_RATE":       nosqlAbortRate,
		"BRIDGE_NOSQL_CHAOS_UNAVAILABLE_RATE": nosqlUnavailableRate,
	}

	t.Run("DynamoDB", func(t *testing.T) {
		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "aws-dynamodb",
			BinaryPath: ddbBin,
			ExtraEnv:   extraEnv,
		})
		runDDBLinearizability(t, rb.BaseURL(), "spanner")
	})

	t.Run("Cosmos", func(t *testing.T) {
		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "azure-cosmos-nosql",
			BinaryPath: cosmosBin,
			ExtraEnv:   extraEnv,
		})
		runCosmosLinearizability(t, rb.BaseURL(), "spanner")
	})
}

func newDDBClient(t *testing.T, endpoint string) *dynamodb.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("chaos-akid", "chaos-secret", "")),
		awsconfig.WithRetryer(func() aws.Retryer { return aws.NopRetryer{} }),
	)
	if err != nil {
		t.Fatalf("awsconfig.LoadDefaultConfig: %v", err)
	}
	return dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

func runWithTransientRetry(ctx context.Context, maxAttempts int, fn func() error) error {
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = fn()
		if err == nil {
			return nil
		}
		// Never retry deterministic condition/validation failures.
		var ccf *ddbtypes.ConditionalCheckFailedException
		var tce *ddbtypes.TransactionCanceledException
		if errors.As(err, &ccf) || errors.As(err, &tce) {
			return err
		}
		if !isNetOrTransientErr(err) {
			return err
		}
		time.Sleep(time.Duration(2+attempt*3) * time.Millisecond)
	}
	return err
}

func extractDDBNum(av ddbtypes.AttributeValue) (int64, error) {
	n, ok := av.(*ddbtypes.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("expected AttributeValueMemberN, got %T", av)
	}
	return strconv.ParseInt(n.Value, 10, 64)
}

func ddbSnapshotAll(ctx context.Context, client *dynamodb.Client, tableName string) (map[string]int64, map[string]int64, error) {
	items := make([]ddbtypes.TransactGetItem, nosqlAccountsCount)
	for i := 0; i < nosqlAccountsCount; i++ {
		items[i] = ddbtypes.TransactGetItem{
			Get: &ddbtypes.Get{
				TableName: aws.String(tableName),
				Key:       ddbKeyForAccount(i),
			},
		}
	}
	var out *dynamodb.TransactGetItemsOutput
	err := runWithTransientRetry(ctx, 10, func() error {
		var rerr error
		out, rerr = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
			TransactItems: items,
		})
		return rerr
	})
	if err != nil {
		return nil, nil, err
	}
	if len(out.Responses) != nosqlAccountsCount {
		return nil, nil, fmt.Errorf("TransactGetItems returned %d responses, want %d", len(out.Responses), nosqlAccountsCount)
	}
	balances := make(map[string]int64, nosqlAccountsCount)
	versions := make(map[string]int64, nosqlAccountsCount)
	for i, r := range out.Responses {
		acct := fmt.Sprintf("acct-%02d", i)
		if len(r.Item) == 0 {
			return nil, nil, fmt.Errorf("TransactGetItems missing item %s", acct)
		}
		bal, berr := extractDDBNum(r.Item["balance"])
		if berr != nil {
			return nil, nil, fmt.Errorf("%s balance: %w", acct, berr)
		}
		ver, verr := extractDDBNum(r.Item["version"])
		if verr != nil {
			return nil, nil, fmt.Errorf("%s version: %w", acct, verr)
		}
		balances[acct] = bal
		versions[acct] = ver
	}
	return balances, versions, nil
}

func runDDBLinearizability(t *testing.T, endpoint, backend string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	client := newDDBClient(t, endpoint)
	tableName := fmt.Sprintf("chaos-bank-%s-%d", backend, time.Now().UnixNano())

	if _, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(tableName),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("PK"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("SK"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("PK"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("SK"), KeyType: ddbtypes.KeyTypeRange},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("CreateTable(%s): %v", tableName, err)
	}

	// Seed K=20 accounts with balance=1000, version=1 (sum=20000).
	for i := 0; i < nosqlAccountsCount; i++ {
		err := runWithTransientRetry(ctx, 10, func() error {
			_, perr := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(tableName),
				Item: map[string]ddbtypes.AttributeValue{
					"PK":      &ddbtypes.AttributeValueMemberS{Value: ddbPartitionForAccount(i)},
					"SK":      &ddbtypes.AttributeValueMemberS{Value: fmt.Sprintf("acct-%02d", i)},
					"balance": &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(nosqlInitialBalance, 10)},
					"version": &ddbtypes.AttributeValueMemberN{Value: "1"},
				},
			})
			return perr
		})
		if err != nil {
			t.Fatalf("seed acct-%02d: %v", i, err)
		}
	}

	hist := history.NewNoSQLHistory(nosqlAccountIDs(), nosqlInitialBalance)

	// Deterministic I-4 pre-contention probe: acct-00 has balance=1000; attempt transfer of 1500.
	// Must fail with TransactionCanceledException, len(CancellationReasons)==2,
	// Reasons[0].Code == "ConditionalCheckFailed", Reasons[1].Code == "None".
	probeInsufficient := true
	probeStart := time.Now().UTC()
	probeErr := runWithTransientRetry(ctx, 10, func() error {
		_, terr := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []ddbtypes.TransactWriteItem{
				{
					Update: &ddbtypes.Update{
						TableName:           aws.String(tableName),
						Key:                 ddbKeyForAccount(0),
						UpdateExpression:    aws.String("SET balance = balance - :d, version = version + :one"),
						ConditionExpression: aws.String("balance >= :d"),
						ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
							":d":   &ddbtypes.AttributeValueMemberN{Value: "1500"},
							":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
						},
					},
				},
				{
					Update: &ddbtypes.Update{
						TableName:        aws.String(tableName),
						Key:              ddbKeyForAccount(1),
						UpdateExpression: aws.String("SET balance = balance + :d, version = version + :one"),
						ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
							":d":   &ddbtypes.AttributeValueMemberN{Value: "1500"},
							":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
						},
					},
				},
			},
		})
		return terr
	})
	probeEnd := time.Now().UTC()
	var probeTCE *ddbtypes.TransactionCanceledException
	if !errors.As(probeErr, &probeTCE) {
		t.Fatalf("I-4 probe: expected TransactionCanceledException, got: %v", probeErr)
	}
	probeReasons := make([]string, len(probeTCE.CancellationReasons))
	for i, r := range probeTCE.CancellationReasons {
		probeReasons[i] = aws.ToString(r.Code)
	}
	hist.RecordTransfer(history.TransferRecord{
		WorkerID:            -1,
		From:                "acct-00",
		To:                  "acct-01",
		Delta:               1500,
		Canceled:            true,
		TxItemsLen:          2,
		CancellationReasons: probeReasons,
		InsufficientBalance: &probeInsufficient,
		StartedAt:           probeStart,
		EndedAt:             probeEnd,
	})

	// Launch W=50 goroutines executing 1,000 total contending operations.
	var opCounter atomic.Int64
	var wg sync.WaitGroup
	var fatalErr atomic.Value

	for w := 0; w < nosqlWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(0x9e3779b97f4a7c15^uint64(workerID+1)), uint64(workerID+17)))

			for {
				opIdx := opCounter.Add(1) - 1
				if opIdx >= nosqlTotalOps {
					return
				}
				roll := rng.IntN(100)

				switch {
				case roll < 60:
					// 60% Atomic Multi-Key Transfer (delta in [1, 50]).
					// Bias half of debits toward hot accounts 0..4 so natural balance exhaustion
					// tests I-2 (>= 0) and I-4 (ConditionalCheckFailed) under live contention.
					var fromIdx int
					if rng.IntN(2) == 0 {
						fromIdx = rng.IntN(5)
					} else {
						fromIdx = rng.IntN(nosqlAccountsCount)
					}
					toIdx := rng.IntN(nosqlAccountsCount - 1)
					if toIdx >= fromIdx {
						toIdx++
					}
					delta := int64(1 + rng.IntN(50))
					fromAcct := fmt.Sprintf("acct-%02d", fromIdx)
					toAcct := fmt.Sprintf("acct-%02d", toIdx)

					start := time.Now().UTC()
					txErr := runWithTransientRetry(ctx, 10, func() error {
						_, terr := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
							TransactItems: []ddbtypes.TransactWriteItem{
								{
									Update: &ddbtypes.Update{
										TableName:           aws.String(tableName),
										Key:                 ddbKeyForAccount(fromIdx),
										UpdateExpression:    aws.String("SET balance = balance - :d, version = version + :one"),
										ConditionExpression: aws.String("balance >= :d"),
										ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
											":d":   &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
											":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
										},
									},
								},
								{
									Update: &ddbtypes.Update{
										TableName:        aws.String(tableName),
										Key:              ddbKeyForAccount(toIdx),
										UpdateExpression: aws.String("SET balance = balance + :d, version = version + :one"),
										ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
											":d":   &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
											":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
										},
									},
								},
							},
						})
						return terr
					})
					end := time.Now().UTC()

					if txErr == nil {
						hist.RecordTransfer(history.TransferRecord{
							WorkerID:  workerID,
							From:      fromAcct,
							To:        toAcct,
							Delta:     delta,
							Committed: true,
							StartedAt: start,
							EndedAt:   end,
						})
						continue
					}
					var tce *ddbtypes.TransactionCanceledException
					if errors.As(txErr, &tce) {
						reasons := make([]string, len(tce.CancellationReasons))
						for i, r := range tce.CancellationReasons {
							reasons[i] = aws.ToString(r.Code)
						}
						hist.RecordTransfer(history.TransferRecord{
							WorkerID:            workerID,
							From:                fromAcct,
							To:                  toAcct,
							Delta:               delta,
							Canceled:            true,
							TxItemsLen:          2,
							CancellationReasons: reasons,
							StartedAt:           start,
							EndedAt:             end,
						})
						continue
					}
					if !isNetOrTransientErr(txErr) {
						fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d TransactWriteItems unexpected error: %w", workerID, txErr))
						return
					}

				case roll < 90:
					// 30% Optimistic-Lock Conditional CAS (version = :v).
					acctIdx := rng.IntN(nosqlAccountsCount)
					acctName := fmt.Sprintf("acct-%02d", acctIdx)

					var getOut *dynamodb.GetItemOutput
					gerr := runWithTransientRetry(ctx, 10, func() error {
						var rerr error
						getOut, rerr = client.GetItem(ctx, &dynamodb.GetItemInput{
							TableName:      aws.String(tableName),
							Key:            ddbKeyForAccount(acctIdx),
							ConsistentRead: aws.Bool(true),
						})
						return rerr
					})
					if gerr != nil {
						if !isNetOrTransientErr(gerr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d GetItem: %w", workerID, gerr))
							return
						}
						continue
					}
					curVer, verr := extractDDBNum(getOut.Item["version"])
					if verr != nil {
						fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d parse version: %w", workerID, verr))
						return
					}

					start := time.Now().UTC()
					uerr := runWithTransientRetry(ctx, 10, func() error {
						_, cerr := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
							TableName:           aws.String(tableName),
							Key:                 ddbKeyForAccount(acctIdx),
							UpdateExpression:    aws.String("SET balance = balance + :zero, version = :nextVer"),
							ConditionExpression: aws.String("version = :curVer"),
							ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
								":zero":    &ddbtypes.AttributeValueMemberN{Value: "0"},
								":curVer":  &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(curVer, 10)},
								":nextVer": &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(curVer+1, 10)},
							},
						})
						return cerr
					})
					end := time.Now().UTC()

					var ccf *ddbtypes.ConditionalCheckFailedException
					switch {
					case uerr == nil:
						hist.RecordCAS(history.CASRecord{
							WorkerID:      workerID,
							Account:       acctName,
							TargetVersion: curVer,
							NextVersion:   curVer + 1,
							Committed:     true,
							StartedAt:     start,
							EndedAt:       end,
						})
					case errors.As(uerr, &ccf):
						hist.RecordCAS(history.CASRecord{
							WorkerID:      workerID,
							Account:       acctName,
							TargetVersion: curVer,
							Conflict:      true,
							StartedAt:     start,
							EndedAt:       end,
						})
					case !isNetOrTransientErr(uerr):
						fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d UpdateItem CAS unexpected error: %w", workerID, uerr))
						return
					}

				default:
					// 10% Consistent Snapshot Audit via TransactGetItems across all 20 accounts.
					start := time.Now().UTC()
					bals, vers, serr := ddbSnapshotAll(ctx, client, tableName)
					end := time.Now().UTC()
					if serr != nil {
						if !isNetOrTransientErr(serr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d TransactGetItems: %w", workerID, serr))
							return
						}
						continue
					}
					hist.RecordSnapshot(history.SnapshotRecord{
						Source:    "TransactGetItems",
						Balances:  bals,
						Versions:  vers,
						StartedAt: start,
						EndedAt:   end,
					})
				}
			}
		}(w)
	}
	wg.Wait()

	if fe := fatalErr.Load(); fe != nil {
		t.Fatal(fe)
	}

	finalBal, finalVer, err := ddbSnapshotAll(ctx, client, tableName)
	if err != nil {
		t.Fatalf("final TransactGetItems snapshot: %v", err)
	}
	hist.SetFinalState(finalBal, finalVer)

	if err := hist.Verify(); err != nil {
		t.Fatalf("DynamoDB (%s) linearizability invariants failed:\n%v", backend, err)
	}
	ct, cxl, cc, cf, snaps := hist.Stats()
	t.Logf("DynamoDB (%s) PASS: transfers_ok=%d canceled=%d cas_ok=%d cas_conflict=%d snapshots=%d",
		backend, ct, cxl, cc, cf, snaps)
}

// --- Cosmos NoSQL REST Gateway Harness ---

type cosmosClient struct {
	baseURL string
	http    *http.Client
	db      string
	coll    string
}

type cosmosDoc struct {
	ID      string `json:"id"`
	PK      string `json:"pk"`
	Balance int64  `json:"balance"`
	Version int64  `json:"version"`
}

type cosmosBatchOp struct {
	OperationType string     `json:"operationType"`
	ID            string     `json:"id,omitempty"`
	IfMatch       string     `json:"ifMatch,omitempty"`
	ResourceBody  *cosmosDoc `json:"resourceBody,omitempty"`
}

type cosmosBatchResult struct {
	StatusCode   int        `json:"statusCode"`
	ETag         string     `json:"eTag,omitempty"`
	ResourceBody *cosmosDoc `json:"resourceBody,omitempty"`
}

func (c *cosmosClient) doJSON(ctx context.Context, method, path string, headers map[string]string, body any) (int, http.Header, []byte, error) {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("x-ms-version", "2020-07-15")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Clone(), respBytes, err
}

func isCosmosTransientStatus(status int) bool {
	return status == 429 || status == 449 || status == http.StatusServiceUnavailable || status == http.StatusInternalServerError
}

func (c *cosmosClient) doWithRetry(ctx context.Context, method, path string, headers map[string]string, body any) (int, http.Header, []byte, error) {
	var (
		status int
		hdr    http.Header
		raw    []byte
		err    error
	)
	for attempt := 0; attempt < 10; attempt++ {
		status, hdr, raw, err = c.doJSON(ctx, method, path, headers, body)
		if err == nil && !isCosmosTransientStatus(status) {
			return status, hdr, raw, nil
		}
		if err != nil && !isNetOrTransientErr(err) {
			return status, hdr, raw, err
		}
		time.Sleep(time.Duration(2+attempt*3) * time.Millisecond)
	}
	return status, hdr, raw, err
}

func (c *cosmosClient) pkHeaders(extra map[string]string) map[string]string {
	h := map[string]string{
		"x-ms-documentdb-partitionkey": `["bank"]`,
	}
	for k, v := range extra {
		h[k] = v
	}
	return h
}

func (c *cosmosClient) readDoc(ctx context.Context, id string) (cosmosDoc, string, error) {
	path := fmt.Sprintf("/dbs/%s/colls/%s/docs/%s", c.db, c.coll, id)
	status, hdr, raw, err := c.doWithRetry(ctx, http.MethodGet, path, c.pkHeaders(nil), nil)
	if err != nil {
		return cosmosDoc{}, "", err
	}
	if status != http.StatusOK {
		return cosmosDoc{}, "", fmt.Errorf("GET %s status=%d body=%s", path, status, string(raw))
	}
	var doc cosmosDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return cosmosDoc{}, "", err
	}
	return doc, hdr.Get("ETag"), nil
}

func (c *cosmosClient) snapshotAll(ctx context.Context) (map[string]int64, map[string]int64, error) {
	ops := make([]cosmosBatchOp, nosqlAccountsCount)
	for i := 0; i < nosqlAccountsCount; i++ {
		ops[i] = cosmosBatchOp{
			OperationType: "Read",
			ID:            fmt.Sprintf("acct-%02d", i),
		}
	}
	path := fmt.Sprintf("/dbs/%s/colls/%s/docs", c.db, c.coll)
	status, _, raw, err := c.doWithRetry(ctx, http.MethodPost, path, c.pkHeaders(map[string]string{
		"x-ms-cosmos-is-batch-request":        "True",
		"x-ms-cosmos-batch-atomic":            "True",
		"x-ms-cosmos-batch-continue-on-error": "False",
	}), ops)
	if err != nil {
		return nil, nil, err
	}
	if status != http.StatusOK {
		return nil, nil, fmt.Errorf("snapshot TransactionalBatch status=%d body=%s", status, string(raw))
	}
	var res []cosmosBatchResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, nil, err
	}
	if len(res) != nosqlAccountsCount {
		return nil, nil, fmt.Errorf("snapshot TransactionalBatch len=%d want=%d", len(res), nosqlAccountsCount)
	}
	balances := make(map[string]int64, nosqlAccountsCount)
	versions := make(map[string]int64, nosqlAccountsCount)
	for i, r := range res {
		acct := fmt.Sprintf("acct-%02d", i)
		if r.StatusCode != http.StatusOK || r.ResourceBody == nil {
			return nil, nil, fmt.Errorf("snapshot item %s status=%d", acct, r.StatusCode)
		}
		balances[acct] = r.ResourceBody.Balance
		versions[acct] = r.ResourceBody.Version
	}
	return balances, versions, nil
}

func runCosmosLinearizability(t *testing.T, endpoint, backend string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("chaosdb_%s_%d", backend, time.Now().UnixNano())
	collName := fmt.Sprintf("accounts_%d", time.Now().UnixNano())
	c := &cosmosClient{
		baseURL: strings.TrimRight(endpoint, "/"),
		http:    &http.Client{Timeout: 10 * time.Second},
		db:      dbName,
		coll:    collName,
	}

	st, _, raw, err := c.doWithRetry(ctx, http.MethodPost, "/dbs", nil, map[string]any{"id": dbName})
	if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
		t.Fatalf("create cosmos db %s failed status=%d err=%v body=%s", dbName, st, err, string(raw))
	}
	st, _, raw, err = c.doWithRetry(ctx, http.MethodPost, fmt.Sprintf("/dbs/%s/colls", dbName), nil, map[string]any{
		"id": collName,
		"partitionKey": map[string]any{
			"paths":   []string{"/pk"},
			"kind":    "Hash",
			"version": 2,
		},
	})
	if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
		t.Fatalf("create cosmos coll %s failed status=%d err=%v body=%s", collName, st, err, string(raw))
	}

	// Seed K=20 accounts inside partition "bank" (balance=1000, version=1).
	docsPath := fmt.Sprintf("/dbs/%s/colls/%s/docs", dbName, collName)
	for i := 0; i < nosqlAccountsCount; i++ {
		doc := cosmosDoc{
			ID:      fmt.Sprintf("acct-%02d", i),
			PK:      "bank",
			Balance: nosqlInitialBalance,
			Version: 1,
		}
		st, _, raw, err := c.doWithRetry(ctx, http.MethodPost, docsPath, c.pkHeaders(nil), doc)
		if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
			t.Fatalf("seed cosmos %s status=%d err=%v body=%s", doc.ID, st, err, string(raw))
		}
	}

	hist := history.NewNoSQLHistory(nosqlAccountIDs(), nosqlInitialBalance)

	var opCounter atomic.Int64
	var wg sync.WaitGroup
	var fatalErr atomic.Value

	for w := 0; w < nosqlWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(0x517cc1b727220a95^uint64(workerID+1)), uint64(workerID+31)))

			for {
				opIdx := opCounter.Add(1) - 1
				if opIdx >= nosqlTotalOps {
					return
				}
				roll := rng.IntN(100)

				switch {
				case roll < 60:
					// 60% Single-partition TransactionalBatch transfer guarded by If-Match ETags.
					fromIdx := rng.IntN(nosqlAccountsCount)
					toIdx := rng.IntN(nosqlAccountsCount - 1)
					if toIdx >= fromIdx {
						toIdx++
					}
					fromAcct := fmt.Sprintf("acct-%02d", fromIdx)
					toAcct := fmt.Sprintf("acct-%02d", toIdx)
					delta := int64(1 + rng.IntN(50))

					docFrom, etagFrom, ferr := c.readDoc(ctx, fromAcct)
					if ferr != nil {
						if !isNetOrTransientErr(ferr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d read %s: %w", workerID, fromAcct, ferr))
							return
						}
						continue
					}
					if docFrom.Balance < delta {
						continue
					}
					docTo, etagTo, terr := c.readDoc(ctx, toAcct)
					if terr != nil {
						if !isNetOrTransientErr(terr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d read %s: %w", workerID, toAcct, terr))
							return
						}
						continue
					}

					ops := []cosmosBatchOp{
						{
							OperationType: "Replace",
							ID:            fromAcct,
							IfMatch:       etagFrom,
							ResourceBody: &cosmosDoc{
								ID:      fromAcct,
								PK:      "bank",
								Balance: docFrom.Balance - delta,
								Version: docFrom.Version + 1,
							},
						},
						{
							OperationType: "Replace",
							ID:            toAcct,
							IfMatch:       etagTo,
							ResourceBody: &cosmosDoc{
								ID:      toAcct,
								PK:      "bank",
								Balance: docTo.Balance + delta,
								Version: docTo.Version + 1,
							},
						},
					}

					start := time.Now().UTC()
					st, _, raw, berr := c.doWithRetry(ctx, http.MethodPost, docsPath, c.pkHeaders(map[string]string{
						"x-ms-cosmos-is-batch-request":        "True",
						"x-ms-cosmos-batch-atomic":            "True",
						"x-ms-cosmos-batch-continue-on-error": "False",
					}), ops)
					end := time.Now().UTC()

					if berr != nil {
						if !isNetOrTransientErr(berr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d TransactionalBatch: %w", workerID, berr))
							return
						}
						continue
					}
					if st == http.StatusOK {
						hist.RecordTransfer(history.TransferRecord{
							WorkerID:  workerID,
							From:      fromAcct,
							To:        toAcct,
							Delta:     delta,
							Committed: true,
							StartedAt: start,
							EndedAt:   end,
						})
						continue
					}
					if st == http.StatusPreconditionFailed {
						// Verify atomic sibling rollback (one 412, one 424 Failed Dependency).
						var res []cosmosBatchResult
						if uerr := json.Unmarshal(raw, &res); uerr == nil && len(res) == 2 {
							has412 := res[0].StatusCode == 412 || res[1].StatusCode == 412
							has424 := res[0].StatusCode == 424 || res[1].StatusCode == 424
							if !has412 || !has424 {
								fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d TransactionalBatch 412 rollback broken: %+v", workerID, res))
								return
							}
						}
						continue
					}
					if !isCosmosTransientStatus(st) {
						fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d TransactionalBatch unexpected status=%d body=%s", workerID, st, string(raw)))
						return
					}

				case roll < 90:
					// 30% Optimistic-Lock Conditional CAS via If-Match ETag.
					acctIdx := rng.IntN(nosqlAccountsCount)
					acct := fmt.Sprintf("acct-%02d", acctIdx)
					doc, etag, rerr := c.readDoc(ctx, acct)
					if rerr != nil {
						if !isNetOrTransientErr(rerr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d read %s: %w", workerID, acct, rerr))
							return
						}
						continue
					}
					docPath := fmt.Sprintf("%s/%s", docsPath, acct)
					updated := cosmosDoc{
						ID:      acct,
						PK:      "bank",
						Balance: doc.Balance,
						Version: doc.Version + 1,
					}
					start := time.Now().UTC()
					st, _, raw, perr := c.doWithRetry(ctx, http.MethodPut, docPath, c.pkHeaders(map[string]string{
						"If-Match": etag,
					}), updated)
					end := time.Now().UTC()

					if perr != nil {
						if !isNetOrTransientErr(perr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d ReplaceItem CAS: %w", workerID, perr))
							return
						}
						continue
					}
					switch st {
					case http.StatusOK:
						hist.RecordCAS(history.CASRecord{
							WorkerID:      workerID,
							Account:       acct,
							TargetVersion: doc.Version,
							TargetETag:    etag,
							NextVersion:   doc.Version + 1,
							Committed:     true,
							StartedAt:     start,
							EndedAt:       end,
						})
					case http.StatusPreconditionFailed:
						hist.RecordCAS(history.CASRecord{
							WorkerID:      workerID,
							Account:       acct,
							TargetVersion: doc.Version,
							TargetETag:    etag,
							Conflict:      true,
							StartedAt:     start,
							EndedAt:       end,
						})
					default:
						if !isCosmosTransientStatus(st) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d ReplaceItem unexpected status=%d body=%s", workerID, st, string(raw)))
							return
						}
					}

				default:
					// 10% Atomic Snapshot Read via TransactionalBatch Read.
					start := time.Now().UTC()
					bals, vers, serr := c.snapshotAll(ctx)
					end := time.Now().UTC()
					if serr != nil {
						if !isNetOrTransientErr(serr) {
							fatalErr.CompareAndSwap(nil, fmt.Errorf("worker %d Cosmos snapshot: %w", workerID, serr))
							return
						}
						continue
					}
					hist.RecordSnapshot(history.SnapshotRecord{
						Source:    "CosmosTransactionalBatchRead",
						Balances:  bals,
						Versions:  vers,
						StartedAt: start,
						EndedAt:   end,
					})
				}
			}
		}(w)
	}
	wg.Wait()

	if fe := fatalErr.Load(); fe != nil {
		t.Fatal(fe)
	}

	finalBal, finalVer, err := c.snapshotAll(ctx)
	if err != nil {
		t.Fatalf("final Cosmos snapshot: %v", err)
	}
	hist.SetFinalState(finalBal, finalVer)

	if err := hist.Verify(); err != nil {
		t.Fatalf("Cosmos (%s) linearizability invariants failed:\n%v", backend, err)
	}
	ct, cxl, cc, cf, snaps := hist.Stats()
	t.Logf("Cosmos (%s) PASS: transfers_ok=%d canceled=%d cas_ok=%d cas_conflict=%d snapshots=%d",
		backend, ct, cxl, cc, cf, snaps)
}
