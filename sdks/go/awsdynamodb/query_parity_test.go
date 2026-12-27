package awsdynamodb_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

type pushdownMemBackend struct {
	*memBackend
	scanRangeCalls int
	docsRead       int
}

func newPushdownMemBackend() *pushdownMemBackend {
	return &pushdownMemBackend{memBackend: newMemBackend()}
}

func (p *pushdownMemBackend) ScanRange(ctx context.Context, collection string, kr coretypes.KeyRange, maxReadDocs int) (awsdynamodb.RangeScanResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recordMetadata(ctx)
	p.scanRangeCalls++

	col := p.cols[collection]
	docs := make([]awsdynamodb.StoredDoc, 0, len(col))
	for id, fields := range col {
		if !matchesKeyRange(id, kr) {
			continue
		}
		cp := make(map[string]any, len(fields))
		for k, v := range fields {
			cp[k] = v
		}
		docs = append(docs, awsdynamodb.StoredDoc{ID: id, Fields: cp})
	}
	sort.Slice(docs, func(i, j int) bool {
		if kr.Descending {
			return docs[i].ID > docs[j].ID
		}
		return docs[i].ID < docs[j].ID
	})
	hasMore := false
	if maxReadDocs > 0 && len(docs) > maxReadDocs {
		hasMore = true
		docs = docs[:maxReadDocs]
	} else if maxReadDocs > 0 && len(docs) == maxReadDocs {
		hasMore = true
	}
	p.docsRead += len(docs)
	return awsdynamodb.RangeScanResult{Docs: docs, HasMore: hasMore}, nil
}

func matchesKeyRange(id string, kr coretypes.KeyRange) bool {
	if kr.PrefixID != "" && !strings.HasPrefix(id, kr.PrefixID) {
		return false
	}
	if kr.StartAt != "" && id < kr.StartAt {
		return false
	}
	if kr.AfterID != "" && id <= kr.AfterID {
		return false
	}
	if kr.EndAt != "" && id > kr.EndAt {
		return false
	}
	if kr.EndBefore != "" && id >= kr.EndBefore {
		return false
	}
	if kr.StartAfter != "" {
		if kr.Descending && id >= kr.StartAfter {
			return false
		}
		if !kr.Descending && id <= kr.StartAfter {
			return false
		}
	}
	return true
}

func intPtr(v int) *int    { return &v }
func boolPtr(v bool) *bool { return &v }

func TestQueryAndScanPaginationPushdownAndPreFilterLimit(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	for i := range 50 {
		status := "skip"
		if i == 2 || i == 3 || i == 5 || i == 49 {
			status = "keep"
		}
		if err := c.PutItem(ctx, "Events", awsdynamodb.Item{
			"PK":     awsdynamodb.StringAV("U1"),
			"SK":     awsdynamodb.StringAV(fmt.Sprintf("%03d", i)),
			"status": awsdynamodb.StringAV(status),
		}, ""); err != nil {
			t.Fatalf("PutItem U1/%d: %v", i, err)
		}
	}
	for i := range 2 {
		if err := c.PutItem(ctx, "Events", awsdynamodb.Item{
			"PK":     awsdynamodb.StringAV("U2"),
			"SK":     awsdynamodb.StringAV(fmt.Sprintf("%03d", i)),
			"status": awsdynamodb.StringAV("keep"),
		}, ""); err != nil {
			t.Fatalf("PutItem U2/%d: %v", i, err)
		}
	}

	// Pre-filter Limit=2 reads at most 3 docs (Limit+1) even when FilterExpression filters page 1 out.
	pb.docsRead = 0
	page1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Events",
		KeyConditionExpression:    "PK = :pk",
		FilterExpression:          "#s = :keep",
		ExpressionAttributeNames:  map[string]string{"#s": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":keep": awsdynamodb.StringAV("keep")},
		Limit:                     intPtr(2),
	})
	if err != nil {
		t.Fatalf("Query page1: %v", err)
	}
	if len(page1.Items) != 0 || page1.Count != 0 || page1.ScannedCount != 2 {
		t.Fatalf("page1 = %+v, want empty items, Count=0, ScannedCount=2", page1)
	}
	if pb.docsRead != 3 {
		t.Fatalf("docsRead = %d, want 3 (Limit+1 pushdown)", pb.docsRead)
	}
	if page1.LastEvaluatedKey == nil || *page1.LastEvaluatedKey["SK"].S != "001" {
		t.Fatalf("LastEvaluatedKey = %+v, want SK=001", page1.LastEvaluatedKey)
	}

	var seen []string
	esk := page1.LastEvaluatedKey
	for esk != nil {
		resp, err := c.QueryPage(ctx, awsdynamodb.QueryInput{
			TableName:                 "Events",
			KeyConditionExpression:    "PK = :pk",
			FilterExpression:          "#s = :keep",
			ExpressionAttributeNames:  map[string]string{"#s": "status"},
			ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":keep": awsdynamodb.StringAV("keep")},
			ExclusiveStartKey:         esk,
			Limit:                     intPtr(2),
		})
		if err != nil {
			t.Fatalf("QueryPage: %v", err)
		}
		for _, it := range resp.Items {
			seen = append(seen, *it["SK"].S)
		}
		esk = resp.LastEvaluatedKey
	}
	if !reflect.DeepEqual(seen, []string{"002", "003", "005", "049"}) {
		t.Fatalf("forward paginated SKs = %v, want [002 003 005 049]", seen)
	}

	// Reverse pagination (ScanIndexForward=false).
	var rev []string
	esk = nil
	for {
		resp, err := c.Query(ctx, awsdynamodb.QueryInput{
			TableName:                 "Events",
			KeyConditionExpression:    "PK = :pk",
			FilterExpression:          "#s = :keep",
			ExpressionAttributeNames:  map[string]string{"#s": "status"},
			ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":keep": awsdynamodb.StringAV("keep")},
			ExclusiveStartKey:         esk,
			Limit:                     intPtr(5),
			ScanIndexForward:          boolPtr(false),
		})
		if err != nil {
			t.Fatalf("reverse Query: %v", err)
		}
		for _, it := range resp.Items {
			rev = append(rev, *it["SK"].S)
		}
		esk = resp.LastEvaluatedKey
		if esk == nil {
			break
		}
	}
	if !reflect.DeepEqual(rev, []string{"049", "005", "003", "002"}) {
		t.Fatalf("reverse paginated SKs = %v, want [049 005 003 002]", rev)
	}

	// Scan & ScanPage pre-filter Limit + cursor loop + Select=COUNT.
	pb.docsRead = 0
	sp1, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName:                 "Events",
		FilterExpression:          "#s = :keep",
		ExpressionAttributeNames:  map[string]string{"#s": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":keep": awsdynamodb.StringAV("keep")},
		Limit:                     intPtr(2),
	})
	if err != nil {
		t.Fatalf("Scan page1: %v", err)
	}
	if len(sp1.Items) != 0 || sp1.ScannedCount != 2 || pb.docsRead != 3 {
		t.Fatalf("Scan page1 = %+v docsRead=%d", sp1, pb.docsRead)
	}
	var scanKeys []string
	esk = sp1.LastEvaluatedKey
	for esk != nil {
		sr, err := c.ScanPage(ctx, awsdynamodb.ScanInput{
			TableName:                 "Events",
			FilterExpression:          "#s = :keep",
			ExpressionAttributeNames:  map[string]string{"#s": "status"},
			ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":keep": awsdynamodb.StringAV("keep")},
			ExclusiveStartKey:         esk,
			Limit:                     intPtr(10),
		})
		if err != nil {
			t.Fatalf("ScanPage: %v", err)
		}
		for _, it := range sr.Items {
			scanKeys = append(scanKeys, *it["PK"].S+":"+*it["SK"].S)
		}
		esk = sr.LastEvaluatedKey
	}
	wantScan := []string{"U1:002", "U1:003", "U1:005", "U1:049", "U2:000", "U2:001"}
	if !reflect.DeepEqual(scanKeys, wantScan) {
		t.Fatalf("Scan keys = %v, want %v", scanKeys, wantScan)
	}

	cntOut, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName: "Events",
		Select:    "COUNT",
	})
	if err != nil {
		t.Fatalf("Scan COUNT: %v", err)
	}
	if cntOut.Count != 52 || cntOut.Items != nil {
		t.Fatalf("Scan COUNT = %+v, want Count=52 and Items=nil", cntOut)
	}

	// Parallel scan segments cover all 52 items without overlap.
	seg0, err := c.Scan(ctx, awsdynamodb.ScanInput{TableName: "Events", Segment: 0, TotalSegments: 2})
	if err != nil {
		t.Fatalf("Scan seg0: %v", err)
	}
	seg1, err := c.Scan(ctx, awsdynamodb.ScanInput{TableName: "Events", Segment: 1, TotalSegments: 2})
	if err != nil {
		t.Fatalf("Scan seg1: %v", err)
	}
	if seg0.Count+seg1.Count != 52 {
		t.Fatalf("parallel scan counts = %d + %d, want 52", seg0.Count, seg1.Count)
	}

	// Invalid Limit <= 0 returns ErrValidation.
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Events",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
		Limit:                     intPtr(0),
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for Query Limit=0, got %v", err)
	}
	if _, err := c.Scan(ctx, awsdynamodb.ScanInput{TableName: "Events", Limit: intPtr(0)}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for Scan Limit=0, got %v", err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement: `SELECT * FROM "Events"`,
		Limit:     intPtr(0),
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for ExecuteStatement Limit=0, got %v", err)
	}
}

func TestQuerySupplementalXRangeSortKeyPagination(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	sks := []string{"001", "a/2", "a1", "b2", "m~1", "z9"}
	for _, sk := range sks {
		if err := c.PutItem(ctx, "Paths", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("U1"),
			"SK": awsdynamodb.StringAV(sk),
		}, ""); err != nil {
			t.Fatalf("PutItem %s: %v", sk, err)
		}
	}

	collectAll := func(forward bool, kcExpr string, vals map[string]awsdynamodb.AttributeValue) []string {
		var out []string
		var esk awsdynamodb.Item
		for {
			resp, err := c.Query(ctx, awsdynamodb.QueryInput{
				TableName:                 "Paths",
				KeyConditionExpression:    kcExpr,
				ExpressionAttributeValues: vals,
				ExclusiveStartKey:         esk,
				Limit:                     intPtr(2),
				ScanIndexForward:          boolPtr(forward),
			})
			if err != nil {
				t.Fatalf("Query(%v, %s): %v", forward, kcExpr, err)
			}
			for _, it := range resp.Items {
				out = append(out, *it["SK"].S)
			}
			esk = resp.LastEvaluatedKey
			if esk == nil {
				break
			}
		}
		return out
	}

	pkOnly := map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")}
	if got := collectAll(true, "PK = :pk", pkOnly); !reflect.DeepEqual(got, []string{"001", "a/2", "a1", "b2", "m~1", "z9"}) {
		t.Fatalf("PK-only asc = %v", got)
	}
	if got := collectAll(false, "PK = :pk", pkOnly); !reflect.DeepEqual(got, []string{"z9", "m~1", "b2", "a1", "a/2", "001"}) {
		t.Fatalf("PK-only desc = %v", got)
	}
	if got := collectAll(true, "PK = :pk AND SK >= :sk", map[string]awsdynamodb.AttributeValue{
		":pk": awsdynamodb.StringAV("U1"),
		":sk": awsdynamodb.StringAV("a1"),
	}); !reflect.DeepEqual(got, []string{"a1", "b2", "m~1", "z9"}) {
		t.Fatalf("SK >= a1 asc = %v", got)
	}
	if got := collectAll(true, "PK = :pk AND SK > :sk", map[string]awsdynamodb.AttributeValue{
		":pk": awsdynamodb.StringAV("U1"),
		":sk": awsdynamodb.StringAV("a/2"),
	}); !reflect.DeepEqual(got, []string{"a1", "b2", "m~1", "z9"}) {
		t.Fatalf("SK > a/2 (skFallback) asc = %v", got)
	}
	if got := collectAll(true, "PK = :pk AND begins_with(SK, :p)", map[string]awsdynamodb.AttributeValue{
		":pk": awsdynamodb.StringAV("U1"),
		":p":  awsdynamodb.StringAV("a"),
	}); !reflect.DeepEqual(got, []string{"a/2", "a1"}) {
		t.Fatalf("begins_with(SK, a) = %v", got)
	}
	if got := collectAll(true, "PK = :pk AND SK BETWEEN :lo AND :hi", map[string]awsdynamodb.AttributeValue{
		":pk": awsdynamodb.StringAV("U1"),
		":lo": awsdynamodb.StringAV("a"),
		":hi": awsdynamodb.StringAV("n"),
	}); !reflect.DeepEqual(got, []string{"a/2", "a1", "b2", "m~1"}) {
		t.Fatalf("BETWEEN a AND n = %v", got)
	}
}

func TestGSIAndLSISparseShadowIndexAndConsistentRead(t *testing.T) {
	pb := newPushdownMemBackend()
	schema := ddbcore.TableSchema{
		Name: "Orders",
		PK:   ddbcore.KeyAttr{Name: "pk", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "sk", Type: "S"},
		GSIs: map[string]ddbcore.IndexSchema{
			"gsi_status": {
				Name:           "gsi_status",
				IsGSI:          true,
				PK:             ddbcore.KeyAttr{Name: "status", Type: "S"},
				SK:             &ddbcore.KeyAttr{Name: "priority", Type: "N"},
				ProjectionType: "ALL",
			},
		},
	}
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:    "p",
		Backend:      pb,
		TableSchemas: map[string]ddbcore.TableSchema{"Orders": schema},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	// Seed 2 indexed items and 1 sparse item (missing priority).
	for _, it := range []awsdynamodb.Item{
		{"pk": awsdynamodb.StringAV("O1"), "sk": awsdynamodb.StringAV("1"), "status": awsdynamodb.StringAV("OPEN"), "priority": awsdynamodb.NumAV("10")},
		{"pk": awsdynamodb.StringAV("O2"), "sk": awsdynamodb.StringAV("1"), "status": awsdynamodb.StringAV("OPEN"), "priority": awsdynamodb.NumAV("2")},
		{"pk": awsdynamodb.StringAV("O3"), "sk": awsdynamodb.StringAV("1"), "status": awsdynamodb.StringAV("OPEN")},
	} {
		if err := c.PutItem(ctx, "Orders", it, ""); err != nil {
			t.Fatalf("PutItem: %v", err)
		}
	}
	idxCol := ddbcore.IndexCollectionName("Orders", "gsi_status")
	if got := len(pb.cols[idxCol]); got != 2 {
		t.Fatalf("shadow index count = %d, want 2 (sparse omission)", got)
	}

	// ConsistentRead on GSI must be rejected for Query, Scan, and ExecuteStatement.
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Orders",
		IndexName:                 "gsi_status",
		KeyConditionExpression:    "#st = :st",
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":st": awsdynamodb.StringAV("OPEN")},
		ConsistentRead:            true,
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for ConsistentRead on GSI Query, got %v", err)
	}
	if _, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName:      "Orders",
		IndexName:      "gsi_status",
		ConsistentRead: true,
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for ConsistentRead on GSI Scan, got %v", err)
	}

	// Query GSI ordered by numeric priority (2 then 10), then paginate with Limit=1.
	p1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Orders",
		IndexName:                 "gsi_status",
		KeyConditionExpression:    "#st = :st AND priority >= :p",
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":st": awsdynamodb.StringAV("OPEN"), ":p": awsdynamodb.NumAV("1")},
		Limit:                     intPtr(1),
	})
	if err != nil {
		t.Fatalf("GSI Query p1: %v", err)
	}
	if p1.Count != 1 || *p1.Items[0]["pk"].S != "O2" || p1.LastEvaluatedKey == nil {
		t.Fatalf("GSI Query p1 = %+v, want O2 with LastEvaluatedKey", p1)
	}
	p2, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Orders",
		IndexName:                 "gsi_status",
		KeyConditionExpression:    "#st = :st AND priority >= :p",
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":st": awsdynamodb.StringAV("OPEN"), ":p": awsdynamodb.NumAV("1")},
		ExclusiveStartKey:         p1.LastEvaluatedKey,
		Limit:                     intPtr(1),
	})
	if err != nil {
		t.Fatalf("GSI Query p2: %v", err)
	}
	if p2.Count != 1 || *p2.Items[0]["pk"].S != "O1" || p2.LastEvaluatedKey != nil {
		t.Fatalf("GSI Query p2 = %+v, want O1 and nil LastEvaluatedKey", p2)
	}

	// UpdateItem changes GSI key -> old shadow doc removed, new shadow doc added.
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Orders",
		Key:                       awsdynamodb.Item{"pk": awsdynamodb.StringAV("O2"), "sk": awsdynamodb.StringAV("1")},
		UpdateExpression:          "SET #st = :closed",
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":closed": awsdynamodb.StringAV("CLOSED")},
	}); err != nil {
		t.Fatalf("UpdateItem GSI sync: %v", err)
	}
	openAfter, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Orders",
		IndexName:                 "gsi_status",
		KeyConditionExpression:    "#st = :st",
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":st": awsdynamodb.StringAV("OPEN")},
	})
	if err != nil {
		t.Fatalf("Query OPEN after update: %v", err)
	}
	if openAfter.Count != 1 || *openAfter.Items[0]["pk"].S != "O1" {
		t.Fatalf("OPEN after update = %+v, want only O1", openAfter)
	}

	// DeleteItem removes shadow doc.
	if err := c.DeleteItem(ctx, "Orders", awsdynamodb.Item{"pk": awsdynamodb.StringAV("O1"), "sk": awsdynamodb.StringAV("1")}); err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	scanIdx, err := c.Scan(ctx, awsdynamodb.ScanInput{TableName: "Orders", IndexName: "gsi_status"})
	if err != nil {
		t.Fatalf("Scan GSI: %v", err)
	}
	if scanIdx.Count != 1 || *scanIdx.Items[0]["pk"].S != "O2" {
		t.Fatalf("Scan GSI after delete = %+v, want only O2", scanIdx)
	}
}

func TestUpdateItemExpressionsReturnValuesAndNativeTimePreservation(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	nativeTime := time.Date(2026, 11, 1, 12, 30, 0, 0, time.UTC)
	pb.cols["Profiles"] = map[string]map[string]any{
		"U#1#~#A": {
			"PK":        "U#1",
			"SK":        "A",
			"score":     int64(42),
			"tags":      []any{"a", "b"},
			"labels":    []any{"red", "blue"},
			"meta":      map[string]any{"tier": "silver", "note": "keep"},
			"createdAt": nativeTime,
			"dropMe":    "bye",
			"_ddb_meta": map[string]any{"sets": map[string]any{"labels": "SS"}},
		},
	}

	ctx := c.WithAuditActor(context.Background(), core.AuditActor{Actor: "bob@corp.com", Reason: "update-test", OIDCToken: "secret-tok"})

	// Conditional check failure.
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "SET score = :z",
		ConditionExpression:       "score = :wrong",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":z": awsdynamodb.NumAV("0"), ":wrong": awsdynamodb.NumAV("999")},
	}); !errors.Is(err, awsdynamodb.ErrConditionalCheckFailed) {
		t.Fatalf("expected ErrConditionalCheckFailed, got %v", err)
	}

	// SET (arithmetic, if_not_exists, list_append, nested path), REMOVE, ADD, DELETE + UPDATED_NEW.
	out, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName: "Profiles",
		Key:       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression: "SET score = score + :inc, #m.#t = if_not_exists(#m.absent, :gold), tags = list_append(tags, :extra) " +
			"REMOVE dropMe ADD visits :one DELETE labels :red",
		ConditionExpression: "score = :cur",
		ExpressionAttributeNames: map[string]string{
			"#m": "meta",
			"#t": "tier",
		},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{
			":inc":   awsdynamodb.NumAV("8"),
			":one":   awsdynamodb.NumAV("1"),
			":gold":  awsdynamodb.StringAV("gold"),
			":extra": awsdynamodb.ListAV([]awsdynamodb.AttributeValue{awsdynamodb.StringAV("c")}),
			":red":   awsdynamodb.SSAV([]string{"red"}),
			":cur":   awsdynamodb.NumAV("42"),
		},
		ReturnValues: "UPDATED_NEW",
	})
	if err != nil {
		t.Fatalf("UpdateItem: %v", err)
	}
	if out.Attributes == nil || *out.Attributes["score"].N != "50" || *out.Attributes["visits"].N != "1" {
		t.Fatalf("UPDATED_NEW = %+v, want score=50 and visits=1", out.Attributes)
	}
	if _, hasCreatedAt := out.Attributes["createdAt"]; hasCreatedAt {
		t.Fatalf("UPDATED_NEW should not include untouched createdAt: %+v", out.Attributes)
	}
	addSetOut, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "ADD labels :green",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":green": awsdynamodb.SSAV([]string{"green"})},
		ReturnValues:              "ALL_NEW",
	})
	if err != nil {
		t.Fatalf("UpdateItem ADD labels: %v", err)
	}
	if !reflect.DeepEqual(addSetOut.Attributes["labels"].SS, []string{"blue", "green"}) {
		t.Fatalf("labels after DELETE+ADD = %v, want [blue green]", addSetOut.Attributes["labels"].SS)
	}

	// Verify PreserveNativeTimeFields kept native time.Time in stored Firestore doc.
	stored := pb.cols["Profiles"]["U#1#~#A"]
	if ts, ok := stored["createdAt"].(time.Time); !ok || !ts.Equal(nativeTime) {
		t.Fatalf("expected native time.Time preserved, got %T %v", stored["createdAt"], stored["createdAt"])
	}
	if _, hasDropMe := stored["dropMe"]; hasDropMe {
		t.Fatal("expected dropMe removed")
	}

	// Verify audit header recorded and OIDCToken never leaked.
	if len(pb.recordedReasons) == 0 || !strings.Contains(pb.recordedReasons[len(pb.recordedReasons)-1], "actor=bob@corp.com") {
		t.Fatalf("expected audit reason recorded, got %v", pb.recordedReasons)
	}
	for _, r := range pb.recordedReasons {
		if strings.Contains(r, "secret-tok") {
			t.Fatalf("OIDCToken leaked in reason: %q", r)
		}
	}

	// ReturnValues ALL_OLD, UPDATED_OLD, ALL_NEW, NONE + StrictEnvelope mode.
	cStrict, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:  "p",
		SchemaMode: core.StrictEnvelope,
		Backend:    pb,
	})
	if err != nil {
		t.Fatalf("NewClient strict: %v", err)
	}
	defer func() { _ = cStrict.Close() }()

	updStrict, err := cStrict.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "SET score = score - :dec",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":dec": awsdynamodb.NumAV("1")},
		ReturnValues:              "UPDATED_OLD",
	})
	if err != nil {
		t.Fatalf("strict UpdateItem: %v", err)
	}
	if *updStrict.Attributes["score"].N != "50" {
		t.Fatalf("UPDATED_OLD score = %v, want 50", updStrict.Attributes)
	}
	if _, hasRaw := pb.cols["Profiles"]["U#1#~#A"][awsdynamodb.StrictRawField].(string); !hasRaw {
		t.Fatal("expected _ddb_raw in STRICT_ENVELOPE")
	}

	allOldOut, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "SET score = :s",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":s": awsdynamodb.NumAV("77")},
		ReturnValues:              "ALL_OLD",
	})
	if err != nil || *allOldOut.Attributes["score"].N != "49" {
		t.Fatalf("ALL_OLD = %+v err=%v", allOldOut, err)
	}
	noneOut, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "SET score = :s",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":s": awsdynamodb.NumAV("88")},
		ReturnValues:              "NONE",
	})
	if err != nil || noneOut.Attributes != nil {
		t.Fatalf("NONE = %+v err=%v", noneOut, err)
	}

	// 400 KiB item size limit enforced.
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "Profiles",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U#1"), "SK": awsdynamodb.StringAV("A")},
		UpdateExpression:          "SET big = :b",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":b": awsdynamodb.StringAV(strings.Repeat("x", awsdynamodb.MaxDynamoDBItemBytes+1))},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation over 400 KiB, got %v", err)
	}
}

func TestExecuteStatementPartiQLSelectInsertUpdateDelete(t *testing.T) {
	pb := newPushdownMemBackend()
	schema := ddbcore.TableSchema{
		Name: "Items",
		PK:   ddbcore.KeyAttr{Name: "PK", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "SK", Type: "S"},
		GSIs: map[string]ddbcore.IndexSchema{
			"gsi_cat": {
				Name:           "gsi_cat",
				IsGSI:          true,
				PK:             ddbcore.KeyAttr{Name: "cat", Type: "S"},
				SK:             &ddbcore.KeyAttr{Name: "rank", Type: "N"},
				ProjectionType: "ALL",
			},
		},
	}
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:    "p",
		Backend:      pb,
		TableSchemas: map[string]ddbcore.TableSchema{"Items": schema},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	// INSERT + DuplicateItemException.
	for i := 1; i <= 3; i++ {
		if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
			Statement: `INSERT INTO "Items" VALUE {'PK': ?, 'SK': ?, 'cat': ?, 'rank': ?}`,
			Parameters: []awsdynamodb.AttributeValue{
				awsdynamodb.StringAV("U1"),
				awsdynamodb.StringAV(fmt.Sprintf("S%d", i)),
				awsdynamodb.StringAV("books"),
				awsdynamodb.NumAV(strconv.Itoa(4 - i)),
			},
		}); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement: `INSERT INTO "Items" VALUE {'PK': ?, 'SK': ?}`,
		Parameters: []awsdynamodb.AttributeValue{
			awsdynamodb.StringAV("U1"),
			awsdynamodb.StringAV("S1"),
		},
	}); !errors.Is(err, awsdynamodb.ErrDuplicateItem) {
		t.Fatalf("expected ErrDuplicateItem, got %v", err)
	}

	// SELECT with ORDER BY + Limit + NextToken pagination.
	p1, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT SK, rank FROM "Items" WHERE PK = ? ORDER BY SK DESC`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1")},
		Limit:      intPtr(2),
	})
	if err != nil {
		t.Fatalf("SELECT p1: %v", err)
	}
	if len(p1.Items) != 2 || *p1.Items[0]["SK"].S != "S3" || *p1.Items[0]["rank"].N != "1" || p1.NextToken == "" {
		t.Fatalf("SELECT p1 = %+v", p1)
	}
	p2, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT SK, rank FROM "Items" WHERE PK = ? ORDER BY SK DESC`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1")},
		Limit:      intPtr(2),
		NextToken:  p1.NextToken,
	})
	if err != nil {
		t.Fatalf("SELECT p2: %v", err)
	}
	if len(p2.Items) != 1 || *p2.Items[0]["SK"].S != "S1" || p2.NextToken != "" {
		t.Fatalf("SELECT p2 = %+v", p2)
	}

	// SELECT on GSI shadow index.
	idxOut, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "Items"."gsi_cat" WHERE cat = ? AND rank >= ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("books"), awsdynamodb.NumAV("2")},
	})
	if err != nil {
		t.Fatalf("SELECT GSI: %v", err)
	}
	if len(idxOut.Items) != 2 {
		t.Fatalf("SELECT GSI count = %d, want 2", len(idxOut.Items))
	}

	// ConsistentRead on GSI rejected.
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:      `SELECT * FROM "Items"."gsi_cat" WHERE cat = ?`,
		Parameters:     []awsdynamodb.AttributeValue{awsdynamodb.StringAV("books")},
		ConsistentRead: true,
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for ConsistentRead on GSI PartiQL, got %v", err)
	}

	// UPDATE + DELETE sync shadow index.
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "Items" SET rank = ? WHERE PK = ? AND SK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.NumAV("99"), awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S3")},
	}); err != nil {
		t.Fatalf("PartiQL UPDATE: %v", err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `DELETE FROM "Items" WHERE PK = ? AND SK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S1")},
	}); err != nil {
		t.Fatalf("PartiQL DELETE: %v", err)
	}
	after, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "Items",
		IndexName:                 "gsi_cat",
		KeyConditionExpression:    "cat = :c",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":c": awsdynamodb.StringAV("books")},
	})
	if err != nil {
		t.Fatalf("Query GSI after PartiQL muts: %v", err)
	}
	if after.Count != 2 || *after.Items[0]["SK"].S != "S2" || *after.Items[1]["rank"].N != "99" {
		t.Fatalf("GSI after PartiQL muts = %+v", after)
	}
}

func TestResidualScanDocsCeilingEnforcement(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	for i := range 6 {
		if err := c.PutItem(ctx, "CapTbl", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV(fmt.Sprintf("K#%d", i)),
			"v":  awsdynamodb.NumAV(strconv.Itoa(i)),
		}, ""); err != nil {
			t.Fatalf("PutItem: %v", err)
		}
	}

	t.Setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "5")
	pb.docsRead = 0
	_, err = c.Scan(ctx, awsdynamodb.ScanInput{
		TableName:                 "CapTbl",
		FilterExpression:          "v >= :z",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":z": awsdynamodb.NumAV("0")},
	})
	if !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation when exceeding scan cap, got %v", err)
	}
	var be *awsdynamodb.BridgeError
	if !errors.As(err, &be) || be.ErrorOrigin != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("expected ErrorOrigin=%q, got %+v", coretypes.OriginBridgeSemanticStrict, be)
	}
	if pb.docsRead != 6 {
		t.Fatalf("docsRead = %d, want 6 (bounded read stop at maxScanDocs+1)", pb.docsRead)
	}

	// "0" disables the ceiling.
	t.Setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "0")
	out, err := c.Scan(ctx, awsdynamodb.ScanInput{TableName: "CapTbl"})
	if err != nil || out.Count != 6 {
		t.Fatalf("Scan with cap=0: out=%+v err=%v", out, err)
	}

	// Options.MaxResidualScanDocs overrides env var.
	cCap, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pb,
		MaxResidualScanDocs: intPtr(3),
	})
	if err != nil {
		t.Fatalf("NewClient cCap: %v", err)
	}
	defer func() { _ = cCap.Close() }()
	if _, err := cCap.Scan(ctx, awsdynamodb.ScanInput{TableName: "CapTbl"}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for Options.MaxResidualScanDocs=3, got %v", err)
	}
}

func TestConcurrentOperationsRace(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	if err := c.PutItem(ctx, "RaceTbl", awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("R1"),
		"SK": awsdynamodb.StringAV("0"),
		"n":  awsdynamodb.NumAV("0"),
	}, ""); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 30)
	for i := range 10 {
		wg.Add(3)
		go func(idx int) {
			defer wg.Done()
			if _, uerr := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
				TableName:                 "RaceTbl",
				Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("R1"), "SK": awsdynamodb.StringAV("0")},
				UpdateExpression:          "ADD n :one",
				ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":one": awsdynamodb.NumAV("1")},
			}); uerr != nil {
				errs <- uerr
			}
			_ = idx
		}(i)
		go func() {
			defer wg.Done()
			if _, qerr := c.Query(ctx, awsdynamodb.QueryInput{
				TableName:                 "RaceTbl",
				KeyConditionExpression:    "PK = :pk",
				ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("R1")},
			}); qerr != nil {
				errs <- qerr
			}
		}()
		go func() {
			defer wg.Done()
			if _, serr := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
				Statement:  `SELECT * FROM "RaceTbl" WHERE PK = ?`,
				Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("R1")},
			}); serr != nil {
				errs <- serr
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent op failed: %v", e)
	}

	got, err := c.GetItem(ctx, "RaceTbl", awsdynamodb.Item{"PK": awsdynamodb.StringAV("R1"), "SK": awsdynamodb.StringAV("0")})
	if err != nil || *got["n"].N != "10" {
		t.Fatalf("after 10 concurrent ADDs: got=%+v err=%v", got, err)
	}
}

// --- Golden Query Parity Tests (ddb-expr.golden.json & ddb-partiql.golden.json) ---

type goldenQueryFile struct {
	SchemaVersion string              `json:"schemaVersion"`
	DSL           string              `json:"dsl"`
	SeedDataset   string              `json:"seedDataset"`
	Vectors       []goldenQueryVector `json:"vectors"`
}

type goldenQueryVector struct {
	ID       string              `json:"id"`
	DSL      string              `json:"dsl"`
	SubMode  string              `json:"subMode"`
	Input    json.RawMessage     `json:"input"`
	Expected goldenQueryExpected `json:"expected"`
}

type goldenQueryExpected struct {
	Status     int              `json:"status"`
	ErrorCode  string           `json:"errorCode"`
	MatchedIDs []string         `json:"matchedIds"`
	Items      []map[string]any `json:"items"`
	Matched    *bool            `json:"matched"`
}

type tortureSeedFile struct {
	Records []map[string]any `json:"records"`
}

func findRepoRootForQueries(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		if _, err := os.Stat(filepath.Join(dir, "conformance")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("could not find repo root containing conformance/")
	return ""
}

func tortureSchemaForSDK(name string) ddbcore.TableSchema {
	gsi := ddbcore.IndexSchema{
		IsGSI:          true,
		PK:             ddbcore.KeyAttr{Name: "status", Type: "S"},
		SK:             &ddbcore.KeyAttr{Name: "count", Type: "N"},
		ProjectionType: "ALL",
	}
	gsiDash := gsi
	gsiDash.Name = "gsi-status"
	gsiUnder := gsi
	gsiUnder.Name = "gsi_status"
	return ddbcore.TableSchema{
		Name: name,
		PK:   ddbcore.KeyAttr{Name: "pk", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "sk", Type: "S"},
		GSIs: map[string]ddbcore.IndexSchema{
			"gsi-status": gsiDash,
			"gsi_status": gsiUnder,
		},
	}
}

func loadTortureSeedItemsForSDK(t *testing.T, path string) ([]awsdynamodb.Item, map[string]awsdynamodb.Item) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	var sf tortureSeedFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		t.Fatalf("Unmarshal(%s): %v", path, err)
	}
	out := make([]awsdynamodb.Item, 0, len(sf.Records))
	byID := make(map[string]awsdynamodb.Item, len(sf.Records))
	for _, rec := range sf.Records {
		item := tortureRecordToSDKItem(rec)
		norm, err := ddbcore.ValidateAndNormalizeItem(item)
		if err != nil {
			t.Fatalf("ValidateAndNormalizeItem(%v): %v", rec["id"], err)
		}
		out = append(out, norm)
		if id, ok := rec["id"].(string); ok {
			byID[id] = norm
		}
	}
	return out, byID
}

func tortureRecordToSDKItem(rec map[string]any) awsdynamodb.Item {
	out := make(awsdynamodb.Item, len(rec))
	for k, v := range rec {
		if k == "numDec" {
			continue
		}
		if k == "num" {
			if decStr, ok := rec["numDec"].(string); ok && decStr != "" {
				out["num"] = awsdynamodb.NumAV(decStr)
				continue
			}
		}
		if k == "bin" {
			if s, ok := v.(string); ok {
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					out["bin"] = awsdynamodb.BytesAV(b)
					continue
				}
			}
		}
		if k == "sets" {
			if sm, ok := v.(map[string]any); ok {
				setsM := make(map[string]awsdynamodb.AttributeValue, 3)
				if rawSS, ok := sm["ss"].([]any); ok && len(rawSS) > 0 {
					ss := make([]string, 0, len(rawSS))
					for _, x := range rawSS {
						if s, ok := x.(string); ok {
							ss = append(ss, s)
						}
					}
					if len(ss) > 0 {
						setsM["ss"] = awsdynamodb.SSAV(ss)
					}
				}
				if rawNS, ok := sm["ns"].([]any); ok && len(rawNS) > 0 {
					ns := make([]string, 0, len(rawNS))
					for _, x := range rawNS {
						if s, ok := x.(string); ok {
							ns = append(ns, s)
						}
					}
					if len(ns) > 0 {
						setsM["ns"] = awsdynamodb.NSAV(ns)
					}
				}
				if rawBS, ok := sm["bs"].([]any); ok && len(rawBS) > 0 {
					bs := make([][]byte, 0, len(rawBS))
					for _, x := range rawBS {
						if s, ok := x.(string); ok {
							if b, err := base64.StdEncoding.DecodeString(s); err == nil {
								bs = append(bs, b)
							}
						}
					}
					if len(bs) > 0 {
						setsM["bs"] = awsdynamodb.BSAV(bs)
					}
				}
				out["sets"] = awsdynamodb.MapAV(setsM)
				continue
			}
		}
		out[k] = anyToSDKAV(v)
	}
	return out
}

func anyToSDKAV(v any) awsdynamodb.AttributeValue {
	switch tv := v.(type) {
	case nil:
		return awsdynamodb.NullAV(true)
	case bool:
		return awsdynamodb.BoolAV(tv)
	case string:
		return awsdynamodb.StringAV(tv)
	case float64:
		return awsdynamodb.NumAV(strconv.FormatFloat(tv, 'g', -1, 64))
	case int64:
		return awsdynamodb.NumAV(strconv.FormatInt(tv, 10))
	case int:
		return awsdynamodb.NumAV(strconv.Itoa(tv))
	case []any:
		list := make([]awsdynamodb.AttributeValue, len(tv))
		for i, x := range tv {
			list[i] = anyToSDKAV(x)
		}
		return awsdynamodb.ListAV(list)
	case map[string]any:
		if len(tv) == 1 {
			if raw, err := json.Marshal(tv); err == nil {
				var av awsdynamodb.AttributeValue
				if json.Unmarshal(raw, &av) == nil && av.TypeCode() != "" {
					return av
				}
			}
		}
		m := make(map[string]awsdynamodb.AttributeValue, len(tv))
		for k, x := range tv {
			m[k] = anyToSDKAV(x)
		}
		return awsdynamodb.MapAV(m)
	default:
		return awsdynamodb.StringAV(fmt.Sprintf("%v", tv))
	}
}

func decodeAVMap(t *testing.T, raw any) map[string]awsdynamodb.AttributeValue {
	t.Helper()
	if raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("decodeAVMap marshal: %v", err)
	}
	var out map[string]awsdynamodb.AttributeValue
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("decodeAVMap unmarshal: %v", err)
	}
	return out
}

func decodeAVSlice(t *testing.T, raw any) []awsdynamodb.AttributeValue {
	t.Helper()
	if raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("decodeAVSlice marshal: %v", err)
	}
	var out []awsdynamodb.AttributeValue
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("decodeAVSlice unmarshal: %v", err)
	}
	return out
}

func decodeStringMap(raw any) map[string]string {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

func stringFromInput(inMap map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := inMap[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

func TestGoldenQueryVectorsDDBExprAndPartiQL(t *testing.T) {
	root := findRepoRootForQueries(t)
	files := []string{
		"conformance/vectors/queries/ddb-expr.golden.json",
		"conformance/vectors/queries/ddb-partiql.golden.json",
	}

	for _, relPath := range files {
		raw, err := os.ReadFile(filepath.Join(root, relPath))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", relPath, err)
		}
		var gf goldenQueryFile
		if err := json.Unmarshal(raw, &gf); err != nil {
			t.Fatalf("Unmarshal(%s): %v", relPath, err)
		}
		seedItems, byID := loadTortureSeedItemsForSDK(t, filepath.Join(root, gf.SeedDataset))

		pb := newPushdownMemBackend()
		schemas := map[string]ddbcore.TableSchema{
			"torture":     tortureSchemaForSDK("torture"),
			"torture_mut": tortureSchemaForSDK("torture_mut"),
		}
		readClient, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
			ProjectID:    "p",
			Backend:      pb,
			TableSchemas: schemas,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ctx := context.Background()
		for _, it := range seedItems {
			if err := readClient.PutItem(ctx, "torture", it, ""); err != nil {
				t.Fatalf("seed PutItem: %v", err)
			}
		}

		t.Run(gf.DSL, func(t *testing.T) {
			for _, vec := range gf.Vectors {
				var inMap map[string]any
				if len(vec.Input) > 0 {
					if err := json.Unmarshal(vec.Input, &inMap); err != nil {
						t.Fatalf("vector %s unmarshal input: %v", vec.ID, err)
					}
				}
				if inMap == nil {
					inMap = map[string]any{}
				}
				isMut := vec.SubMode == "condition" || vec.SubMode == "update" ||
					inMap["operation"] == "PutItem" || inMap["operation"] == "UpdateItem" || inMap["operation"] == "DeleteItem"

				if !isMut {
					runGoldenVectorOnClient(t, readClient, "torture", vec, inMap, byID)
					continue
				}

				mutBackend := newPushdownMemBackend()
				mutClient, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
					ProjectID:    "p",
					Backend:      mutBackend,
					TableSchemas: schemas,
				})
				if err != nil {
					t.Fatalf("mut NewClient: %v", err)
				}
				if vec.DSL == "ddb-partiql" {
					for i := 0; i < 5 && i < len(seedItems); i++ {
						if err := mutClient.PutItem(ctx, "torture_mut", seedItems[i], ""); err != nil {
							t.Fatalf("seed mut: %v", err)
						}
					}
				} else {
					targetID := stringFromInput(inMap, "targetId")
					if targetID == "" {
						targetID = "rec-00"
					}
					if targetIt, ok := byID[targetID]; ok {
						if err := mutClient.PutItem(ctx, "torture_mut", targetIt, ""); err != nil {
							t.Fatalf("seed mut target: %v", err)
						}
					}
				}
				runGoldenVectorOnClient(t, mutClient, "torture_mut", vec, inMap, byID)
				_ = mutClient.Close()
			}
		})
		_ = readClient.Close()
	}
}

func runGoldenVectorOnClient(
	t *testing.T,
	c *awsdynamodb.Client,
	tableName string,
	vec goldenQueryVector,
	inMap map[string]any,
	byID map[string]awsdynamodb.Item,
) {
	t.Helper()
	ctx := context.Background()

	op := stringFromInput(inMap, "operation")
	if op == "" {
		switch vec.SubMode {
		case "query":
			op = "Query"
		case "scan":
			op = "Scan"
		case "condition":
			op = "PutItem"
		case "update":
			if stringFromInput(inMap, "statement", "Statement") != "" {
				op = "ExecuteStatement"
			} else {
				op = "UpdateItem"
			}
		case "partiql-select", "partiql":
			op = "ExecuteStatement"
		default:
			t.Fatalf("vector %s unsupported subMode %q", vec.ID, vec.SubMode)
		}
	}

	names := decodeStringMap(inMap["expressionAttributeNames"])
	if names == nil {
		names = decodeStringMap(inMap["ExpressionAttributeNames"])
	}
	vals := decodeAVMap(t, inMap["expressionAttributeValues"])
	if vals == nil {
		vals = decodeAVMap(t, inMap["ExpressionAttributeValues"])
	}

	var limPtr *int
	if rawLim, ok := inMap["limit"].(float64); ok && rawLim > 0 {
		v := int(rawLim)
		limPtr = &v
	} else if rawLim, ok := inMap["Limit"].(float64); ok && rawLim > 0 {
		v := int(rawLim)
		limPtr = &v
	}

	var items []awsdynamodb.Item
	var opErr error
	var stmt string

	switch op {
	case "PutItem":
		cond := stringFromInput(inMap, "conditionExpression", "ConditionExpression", "expression")
		targetID := stringFromInput(inMap, "targetId")
		if targetID == "" {
			targetID = "rec-00"
		}
		_, opErr = c.PutItemWithInput(ctx, awsdynamodb.PutItemInput{
			TableName:                 tableName,
			Item:                      byID[targetID],
			ConditionExpression:       cond,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: vals,
		})
	case "UpdateItem":
		upd := stringFromInput(inMap, "updateExpression", "UpdateExpression", "expression")
		cond := stringFromInput(inMap, "conditionExpression", "ConditionExpression")
		targetID := stringFromInput(inMap, "targetId")
		if targetID == "" {
			targetID = "rec-00"
		}
		target := byID[targetID]
		_, opErr = c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
			TableName:                 tableName,
			Key:                       awsdynamodb.Item{"pk": ddbcore.CloneAV(target["pk"]), "sk": ddbcore.CloneAV(target["sk"])},
			UpdateExpression:          upd,
			ConditionExpression:       cond,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: vals,
			ReturnValues:              "ALL_NEW",
		})
	case "Query":
		kc := stringFromInput(inMap, "keyConditionExpression", "KeyConditionExpression", "expression")
		flt := stringFromInput(inMap, "filterExpression", "FilterExpression")
		proj := stringFromInput(inMap, "projectionExpression", "ProjectionExpression")
		idx := stringFromInput(inMap, "indexName", "IndexName")
		var fwdPtr *bool
		if f, ok := inMap["scanIndexForward"].(bool); ok {
			fwdPtr = &f
		}
		cons, _ := inMap["consistentRead"].(bool)
		out, err := c.Query(ctx, awsdynamodb.QueryInput{
			TableName:                 tableName,
			IndexName:                 idx,
			KeyConditionExpression:    kc,
			FilterExpression:          flt,
			ProjectionExpression:      proj,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: vals,
			Limit:                     limPtr,
			ScanIndexForward:          fwdPtr,
			ConsistentRead:            cons,
		})
		opErr = err
		if out != nil {
			items = out.Items
		}
	case "Scan":
		flt := stringFromInput(inMap, "filterExpression", "FilterExpression", "expression")
		proj := stringFromInput(inMap, "projectionExpression", "ProjectionExpression")
		idx := stringFromInput(inMap, "indexName", "IndexName")
		cons, _ := inMap["consistentRead"].(bool)
		out, err := c.Scan(ctx, awsdynamodb.ScanInput{
			TableName:                 tableName,
			IndexName:                 idx,
			FilterExpression:          flt,
			ProjectionExpression:      proj,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: vals,
			Limit:                     limPtr,
			ConsistentRead:            cons,
		})
		opErr = err
		if out != nil {
			items = out.Items
		}
	case "ExecuteStatement":
		stmt = stringFromInput(inMap, "statement", "Statement")
		if tableName == "torture_mut" {
			stmt = strings.ReplaceAll(stmt, `"torture"`, `"torture_mut"`)
		}
		params := decodeAVSlice(t, inMap["parameters"])
		if params == nil {
			params = decodeAVSlice(t, inMap["Parameters"])
		}
		out, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
			Statement:  stmt,
			Parameters: params,
			Limit:      limPtr,
		})
		opErr = err
		if out != nil {
			items = out.Items
		}
	default:
		t.Fatalf("vector %s unsupported op %q", vec.ID, op)
	}

	wantStatus := vec.Expected.Status
	if wantStatus == 0 {
		wantStatus = 200
	}
	if wantStatus >= 400 {
		if opErr == nil {
			t.Fatalf("vector %s (%s): expected error status=%d, got nil", vec.ID, op, wantStatus)
		}
		var be *awsdynamodb.BridgeError
		if vec.Expected.ErrorCode != "" && vec.Expected.ErrorCode != "ResourceNotFoundException" && errors.As(opErr, &be) && be.Code != vec.Expected.ErrorCode {
			t.Fatalf("vector %s (%s): errorCode=%q, want %q (err=%v)", vec.ID, op, be.Code, vec.Expected.ErrorCode, opErr)
		}
		return
	}
	if opErr != nil {
		t.Fatalf("vector %s (%s): unexpected err=%v", vec.ID, op, opErr)
	}

	if vec.Expected.Matched != nil && (op == "Scan" || op == "Query") {
		gotMatched := len(items) > 0
		if gotMatched != *vec.Expected.Matched {
			t.Fatalf("vector %s: matched=%v, want %v", vec.ID, gotMatched, *vec.Expected.Matched)
		}
	}

	if vec.Expected.MatchedIDs != nil && (op == "Scan" || op == "Query" || op == "ExecuteStatement") {
		gotIDs := make([]string, 0, len(items))
		for _, it := range items {
			if idAV, ok := it["id"]; ok && idAV.S != nil {
				gotIDs = append(gotIDs, *idAV.S)
			}
		}
		wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
		if op == "Scan" || (op == "ExecuteStatement" && !strings.Contains(strings.ToUpper(stmt), "ORDER BY")) {
			sort.Strings(gotIDs)
			sort.Strings(wantIDs)
		}
		if !(len(gotIDs) == 0 && len(wantIDs) == 0) && !reflect.DeepEqual(gotIDs, wantIDs) {
			t.Fatalf("vector %s (%s): matchedIds=%v, want %v", vec.ID, op, gotIDs, wantIDs)
		}
	}
}

func TestLimitEqualsMaxResidualScanDocsAndXCursorCeiling(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pb,
		MaxResidualScanDocs: intPtr(5),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	for i := range 6 {
		if err := c.PutItem(ctx, "CapEqTbl", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("P1"),
			"SK": awsdynamodb.StringAV(fmt.Sprintf("%03d", i)),
		}, ""); err != nil {
			t.Fatalf("PutItem %d: %v", i, err)
		}
	}

	// Scan with Limit == MaxResidualScanDocs (5) on 6-item table returns 5 items + LastEvaluatedKey.
	s1, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName: "CapEqTbl",
		Limit:     intPtr(5),
	})
	if err != nil {
		t.Fatalf("Scan(Limit=5): %v", err)
	}
	if s1.Count != 5 || s1.LastEvaluatedKey == nil {
		t.Fatalf("Scan(Limit=5) = %+v, want Count=5 and non-nil LastEvaluatedKey", s1)
	}
	s2, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName:         "CapEqTbl",
		ExclusiveStartKey: s1.LastEvaluatedKey,
		Limit:             intPtr(5),
	})
	if err != nil {
		t.Fatalf("Scan(Limit=5) page2: %v", err)
	}
	if s2.Count != 1 || s2.LastEvaluatedKey != nil {
		t.Fatalf("Scan(Limit=5) page2 = %+v, want Count=1 and nil LastEvaluatedKey", s2)
	}

	// Scan with Limit > MaxResidualScanDocs (6 > 5) still fails with OriginBridgeSemanticStrict.
	_, err = c.Scan(ctx, awsdynamodb.ScanInput{
		TableName: "CapEqTbl",
		Limit:     intPtr(6),
	})
	var be *awsdynamodb.BridgeError
	if !errors.Is(err, awsdynamodb.ErrValidation) || !errors.As(err, &be) || be.ErrorOrigin != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("Scan(Limit=6) = %v, want ErrValidation with OriginBridgeSemanticStrict", err)
	}

	// Query with Limit == MaxResidualScanDocs (5) on 6-item partition returns 5 items + LastEvaluatedKey.
	q1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "CapEqTbl",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("P1")},
		Limit:                     intPtr(5),
	})
	if err != nil {
		t.Fatalf("Query(Limit=5): %v", err)
	}
	if q1.Count != 5 || q1.LastEvaluatedKey == nil {
		t.Fatalf("Query(Limit=5) = %+v, want Count=5 and non-nil LastEvaluatedKey", q1)
	}
	q2, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "CapEqTbl",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("P1")},
		ExclusiveStartKey:         q1.LastEvaluatedKey,
		Limit:                     intPtr(5),
	})
	if err != nil {
		t.Fatalf("Query(Limit=5) page2: %v", err)
	}
	if q2.Count != 1 || q2.LastEvaluatedKey != nil {
		t.Fatalf("Query(Limit=5) page2 = %+v, want Count=1 and nil LastEvaluatedKey", q2)
	}

	// isXCursor loop must enforce MaxResidualScanDocs and stop instead of reading unbounded plain docs.
	pbX := newPushdownMemBackend()
	cX, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pbX,
		MaxResidualScanDocs: intPtr(3),
	})
	if err != nil {
		t.Fatalf("NewClient cX: %v", err)
	}
	defer func() { _ = cX.Close() }()
	for i := range 10 {
		if err := cX.PutItem(ctx, "XCapTbl", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("P1"),
			"SK": awsdynamodb.StringAV(fmt.Sprintf("%03d", i)),
		}, ""); err != nil {
			t.Fatalf("PutItem XCapTbl %d: %v", i, err)
		}
	}
	if err := cX.PutItem(ctx, "XCapTbl", awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("P1"),
		"SK": awsdynamodb.StringAV("z/1"),
	}, ""); err != nil {
		t.Fatalf("PutItem XCapTbl z/1: %v", err)
	}

	pbX.docsRead = 0
	_, err = cX.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "XCapTbl",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("P1")},
		ExclusiveStartKey:         awsdynamodb.Item{"PK": awsdynamodb.StringAV("P1"), "SK": awsdynamodb.StringAV("z/0")},
		Limit:                     intPtr(1),
	})
	be = nil
	if !errors.Is(err, awsdynamodb.ErrValidation) || !errors.As(err, &be) || be.ErrorOrigin != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("isXCursor Query = %v, want ErrValidation with OriginBridgeSemanticStrict", err)
	}
	if pbX.docsRead > 5 {
		t.Fatalf("isXCursor docsRead = %d, expected bounded stop <= 5 (not unbounded 20)", pbX.docsRead)
	}

	// Unbounded Query (Limit=0) with base + supplemental xDocs exceeding MaxResidualScanDocs=3 must fail.
	pbU := newPushdownMemBackend()
	cU, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pbU,
		MaxResidualScanDocs: intPtr(3),
	})
	if err != nil {
		t.Fatalf("NewClient cU: %v", err)
	}
	defer func() { _ = cU.Close() }()
	for _, sk := range []string{"000", "001", "z/1", "z/2"} {
		if err := cU.PutItem(ctx, "XCapUnbounded", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("P1"),
			"SK": awsdynamodb.StringAV(sk),
		}, ""); err != nil {
			t.Fatalf("PutItem %s: %v", sk, err)
		}
	}
	_, err = cU.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "XCapUnbounded",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("P1")},
		ExclusiveStartKey:         awsdynamodb.Item{"PK": awsdynamodb.StringAV("P1"), "SK": awsdynamodb.StringAV("z/0")},
	})
	if !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("unbounded base+xDocs Query = %v, want ErrValidation", err)
	}
}

func TestSchemalessQueryAndExecuteStatementPKOnlyAndLowercasePKSK(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	// 1. Schemaless PK-only table (uppercase PK).
	if err := c.PutItem(ctx, "PKOnlyUpper", awsdynamodb.Item{
		"PK":  awsdynamodb.StringAV("K0"),
		"val": awsdynamodb.StringAV("init"),
	}, ""); err != nil {
		t.Fatalf("PutItem PKOnlyUpper: %v", err)
	}
	qUpper, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "PKOnlyUpper",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("K0")},
	})
	if err != nil {
		t.Fatalf("Query PKOnlyUpper: %v", err)
	}
	if qUpper.Count != 1 || *qUpper.Items[0]["val"].S != "init" {
		t.Fatalf("Query PKOnlyUpper = %+v, want 1 item val=init", qUpper)
	}
	selUpper, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "PKOnlyUpper" WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("K0")},
	})
	if err != nil || len(selUpper.Items) != 1 || *selUpper.Items[0]["val"].S != "init" {
		t.Fatalf("ExecuteStatement SELECT PKOnlyUpper = %+v err=%v", selUpper, err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "PKOnlyUpper" SET val = ? WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("updated"), awsdynamodb.StringAV("K0")},
	}); err != nil {
		t.Fatalf("ExecuteStatement UPDATE PKOnlyUpper: %v", err)
	}
	gotUpper, err := c.GetItem(ctx, "PKOnlyUpper", awsdynamodb.Item{"PK": awsdynamodb.StringAV("K0")})
	if err != nil || *gotUpper["val"].S != "updated" {
		t.Fatalf("GetItem after UPDATE PKOnlyUpper = %+v err=%v", gotUpper, err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `DELETE FROM "PKOnlyUpper" WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("K0")},
	}); err != nil {
		t.Fatalf("ExecuteStatement DELETE PKOnlyUpper: %v", err)
	}
	afterDel, err := c.GetItem(ctx, "PKOnlyUpper", awsdynamodb.Item{"PK": awsdynamodb.StringAV("K0")})
	if err != nil || afterDel != nil {
		t.Fatalf("GetItem after DELETE PKOnlyUpper = %+v err=%v, want nil", afterDel, err)
	}

	// 2. Schemaless pk-only table (lowercase pk).
	if err := c.PutItem(ctx, "PKOnlyLower", awsdynamodb.Item{
		"pk": awsdynamodb.StringAV("k0"),
	}, ""); err != nil {
		t.Fatalf("PutItem PKOnlyLower: %v", err)
	}
	qLowerOnly, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "PKOnlyLower",
		KeyConditionExpression:    "pk = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("k0")},
	})
	if err != nil || qLowerOnly.Count != 1 {
		t.Fatalf("Query PKOnlyLower = %+v err=%v", qLowerOnly, err)
	}
	selLowerOnly, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "PKOnlyLower" WHERE pk = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("k0")},
	})
	if err != nil || len(selLowerOnly.Items) != 1 {
		t.Fatalf("ExecuteStatement PKOnlyLower = %+v err=%v", selLowerOnly, err)
	}

	// 3. Schemaless lowercase pk+sk table with PK-only query and pagination.
	for _, sk := range []string{"S1", "S2"} {
		if err := c.PutItem(ctx, "LowerPKSK", awsdynamodb.Item{
			"pk": awsdynamodb.StringAV("U1"),
			"sk": awsdynamodb.StringAV(sk),
		}, ""); err != nil {
			t.Fatalf("PutItem LowerPKSK %s: %v", sk, err)
		}
	}
	qp1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "LowerPKSK",
		KeyConditionExpression:    "pk = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
		Limit:                     intPtr(1),
	})
	if err != nil || qp1.Count != 1 || *qp1.Items[0]["sk"].S != "S1" || qp1.LastEvaluatedKey == nil {
		t.Fatalf("Query LowerPKSK page1 = %+v err=%v", qp1, err)
	}
	qp2, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "LowerPKSK",
		KeyConditionExpression:    "pk = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
		ExclusiveStartKey:         qp1.LastEvaluatedKey,
		Limit:                     intPtr(1),
	})
	if err != nil || qp2.Count != 1 || *qp2.Items[0]["sk"].S != "S2" || qp2.LastEvaluatedKey != nil {
		t.Fatalf("Query LowerPKSK page2 = %+v err=%v", qp2, err)
	}
	pqlLower, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "LowerPKSK" WHERE pk = ? ORDER BY sk DESC`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1")},
	})
	if err != nil || len(pqlLower.Items) != 2 || *pqlLower.Items[0]["sk"].S != "S2" || *pqlLower.Items[1]["sk"].S != "S1" {
		t.Fatalf("ExecuteStatement LowerPKSK = %+v err=%v", pqlLower, err)
	}
}

func TestReturnValuesOnConditionCheckFailure(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	seed := awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("C1"),
		"SK": awsdynamodb.StringAV("S1"),
		"v":  awsdynamodb.StringAV("orig"),
	}
	if err := c.PutItem(ctx, "CondTbl", seed, ""); err != nil {
		t.Fatalf("seed PutItem: %v", err)
	}

	assertCondItem := func(name string, opErr error, wantItem bool) {
		t.Helper()
		var be *awsdynamodb.BridgeError
		if !errors.Is(opErr, awsdynamodb.ErrConditionalCheckFailed) || !errors.As(opErr, &be) {
			t.Fatalf("%s: expected ErrConditionalCheckFailed, got %v", name, opErr)
		}
		if wantItem {
			if be.Item == nil || *be.Item["v"].S != "orig" {
				t.Fatalf("%s: expected BridgeError.Item with v=orig, got %+v", name, be.Item)
			}
		} else if be.Item != nil {
			t.Fatalf("%s: expected nil BridgeError.Item, got %+v", name, be.Item)
		}
	}

	// PutItemWithInput: empty, "none", "all_old", invalid.
	_, err = c.PutItemWithInput(ctx, awsdynamodb.PutItemInput{
		TableName:           "CondTbl",
		Item:                seed,
		ConditionExpression: "attribute_not_exists(PK)",
	})
	assertCondItem("Put empty", err, false)

	_, err = c.PutItemWithInput(ctx, awsdynamodb.PutItemInput{
		TableName:                           "CondTbl",
		Item:                                seed,
		ConditionExpression:                 "attribute_not_exists(PK)",
		ReturnValuesOnConditionCheckFailure: "none",
	})
	assertCondItem("Put none", err, false)

	_, err = c.PutItemWithInput(ctx, awsdynamodb.PutItemInput{
		TableName:                           "CondTbl",
		Item:                                seed,
		ConditionExpression:                 "attribute_not_exists(PK)",
		ReturnValuesOnConditionCheckFailure: "all_old",
	})
	assertCondItem("Put all_old", err, true)

	if _, err := c.PutItemWithInput(ctx, awsdynamodb.PutItemInput{
		TableName:                           "CondTbl",
		Item:                                seed,
		ReturnValuesOnConditionCheckFailure: "ALL_NEW",
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Put invalid ReturnValuesOnConditionCheckFailure: got %v, want ErrValidation", err)
	}

	// DeleteItemWithInput: empty, "NONE", "ALL_OLD", missing item + ALL_OLD, invalid.
	key := awsdynamodb.Item{"PK": awsdynamodb.StringAV("C1"), "SK": awsdynamodb.StringAV("S1")}
	_, err = c.DeleteItemWithInput(ctx, awsdynamodb.DeleteItemInput{
		TableName:           "CondTbl",
		Key:                 key,
		ConditionExpression: "attribute_not_exists(PK)",
	})
	assertCondItem("Delete empty", err, false)

	_, err = c.DeleteItemWithInput(ctx, awsdynamodb.DeleteItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		ConditionExpression:                 "attribute_not_exists(PK)",
		ReturnValuesOnConditionCheckFailure: "NONE",
	})
	assertCondItem("Delete NONE", err, false)

	_, err = c.DeleteItemWithInput(ctx, awsdynamodb.DeleteItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		ConditionExpression:                 "attribute_not_exists(PK)",
		ReturnValuesOnConditionCheckFailure: "ALL_OLD",
	})
	assertCondItem("Delete ALL_OLD", err, true)

	_, err = c.DeleteItemWithInput(ctx, awsdynamodb.DeleteItemInput{
		TableName:                           "CondTbl",
		Key:                                 awsdynamodb.Item{"PK": awsdynamodb.StringAV("MISSING"), "SK": awsdynamodb.StringAV("S1")},
		ConditionExpression:                 "attribute_exists(PK)",
		ReturnValuesOnConditionCheckFailure: "ALL_OLD",
	})
	assertCondItem("Delete missing ALL_OLD", err, false)

	if _, err := c.DeleteItemWithInput(ctx, awsdynamodb.DeleteItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		ReturnValuesOnConditionCheckFailure: "INVALID",
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Delete invalid ReturnValuesOnConditionCheckFailure: got %v, want ErrValidation", err)
	}

	// UpdateItem: empty, "NONE", "ALL_OLD", invalid.
	_, err = c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "CondTbl",
		Key:                       key,
		UpdateExpression:          "SET v = :nv",
		ConditionExpression:       "attribute_not_exists(PK)",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":nv": awsdynamodb.StringAV("new")},
	})
	assertCondItem("Update empty", err, false)

	_, err = c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		UpdateExpression:                    "SET v = :nv",
		ConditionExpression:                 "attribute_not_exists(PK)",
		ExpressionAttributeValues:           map[string]awsdynamodb.AttributeValue{":nv": awsdynamodb.StringAV("new")},
		ReturnValuesOnConditionCheckFailure: "NONE",
	})
	assertCondItem("Update NONE", err, false)

	_, err = c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		UpdateExpression:                    "SET v = :nv",
		ConditionExpression:                 "attribute_not_exists(PK)",
		ExpressionAttributeValues:           map[string]awsdynamodb.AttributeValue{":nv": awsdynamodb.StringAV("new")},
		ReturnValuesOnConditionCheckFailure: "ALL_OLD",
	})
	assertCondItem("Update ALL_OLD", err, true)

	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                           "CondTbl",
		Key:                                 key,
		UpdateExpression:                    "SET v = :nv",
		ExpressionAttributeValues:           map[string]awsdynamodb.AttributeValue{":nv": awsdynamodb.StringAV("new")},
		ReturnValuesOnConditionCheckFailure: "BOGUS",
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Update invalid ReturnValuesOnConditionCheckFailure: got %v, want ErrValidation", err)
	}
}

func TestSKFallbackDeletedCursorPagination(t *testing.T) {
	pb := newPushdownMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   pb,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	seed := func() {
		for _, sk := range []string{"a/1", "a/2", "a/3"} {
			if err := c.PutItem(ctx, "FBCursor", awsdynamodb.Item{
				"PK": awsdynamodb.StringAV("U1"),
				"SK": awsdynamodb.StringAV(sk),
			}, ""); err != nil {
				t.Fatalf("PutItem %s: %v", sk, err)
			}
		}
	}

	// Ascending: delete cursor item "a/2" between page 1 and page 2.
	seed()
	p1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "FBCursor",
		KeyConditionExpression:    "PK = :pk AND SK >= :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("a/1")},
		Limit:                     intPtr(2),
	})
	if err != nil || p1.Count != 2 || *p1.Items[1]["SK"].S != "a/2" || p1.LastEvaluatedKey == nil {
		t.Fatalf("skFallback asc p1 = %+v err=%v", p1, err)
	}
	if err := c.DeleteItem(ctx, "FBCursor", awsdynamodb.Item{"PK": awsdynamodb.StringAV("U1"), "SK": awsdynamodb.StringAV("a/2")}); err != nil {
		t.Fatalf("DeleteItem a/2: %v", err)
	}
	p2, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "FBCursor",
		KeyConditionExpression:    "PK = :pk AND SK >= :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("a/1")},
		ExclusiveStartKey:         p1.LastEvaluatedKey,
		Limit:                     intPtr(2),
	})
	if err != nil {
		t.Fatalf("skFallback asc p2: %v", err)
	}
	if p2.Count != 1 || *p2.Items[0]["SK"].S != "a/3" || p2.LastEvaluatedKey != nil {
		t.Fatalf("skFallback asc p2 = %+v, want only [a/3] without re-returning a/1", p2)
	}

	// Descending: delete cursor item "a/2" between page 1 and page 2.
	seed()
	dp1, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "FBCursor",
		KeyConditionExpression:    "PK = :pk AND SK >= :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("a/1")},
		ScanIndexForward:          boolPtr(false),
		Limit:                     intPtr(2),
	})
	if err != nil || dp1.Count != 2 || *dp1.Items[1]["SK"].S != "a/2" || dp1.LastEvaluatedKey == nil {
		t.Fatalf("skFallback desc p1 = %+v err=%v", dp1, err)
	}
	if err := c.DeleteItem(ctx, "FBCursor", awsdynamodb.Item{"PK": awsdynamodb.StringAV("U1"), "SK": awsdynamodb.StringAV("a/2")}); err != nil {
		t.Fatalf("DeleteItem a/2 desc: %v", err)
	}
	dp2, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "FBCursor",
		KeyConditionExpression:    "PK = :pk AND SK >= :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("a/1")},
		ScanIndexForward:          boolPtr(false),
		ExclusiveStartKey:         dp1.LastEvaluatedKey,
		Limit:                     intPtr(2),
	})
	if err != nil {
		t.Fatalf("skFallback desc p2: %v", err)
	}
	if dp2.Count != 1 || *dp2.Items[0]["SK"].S != "a/1" || dp2.LastEvaluatedKey != nil {
		t.Fatalf("skFallback desc p2 = %+v, want only [a/1] without re-returning a/3", dp2)
	}
}

func TestUpdateItemRejectsKeyMutationAndScanAllowsKeyFilter(t *testing.T) {
	pb := newPushdownMemBackend()
	schema := ddbcore.TableSchema{
		Name: "KeyGuard",
		PK:   ddbcore.KeyAttr{Name: "PK", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "SK", Type: "S"},
	}
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:    "p",
		Backend:      pb,
		TableSchemas: map[string]ddbcore.TableSchema{"KeyGuard": schema},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()

	for _, sk := range []string{"S1", "S2"} {
		if err := c.PutItem(ctx, "KeyGuard", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("U1"),
			"SK": awsdynamodb.StringAV(sk),
			"v":  awsdynamodb.StringAV("ok"),
		}, ""); err != nil {
			t.Fatalf("PutItem: %v", err)
		}
	}

	// UpdateItem attempting to mutate PK or SK must return ErrValidation.
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "KeyGuard",
		Key:                       awsdynamodb.Item{"PK": awsdynamodb.StringAV("U1"), "SK": awsdynamodb.StringAV("S1")},
		UpdateExpression:          "SET PK = :x",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":x": awsdynamodb.StringAV("U2")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("UpdateItem SET PK = :x got %v, want ErrValidation", err)
	}
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:        "KeyGuard",
		Key:              awsdynamodb.Item{"PK": awsdynamodb.StringAV("U1"), "SK": awsdynamodb.StringAV("S1")},
		UpdateExpression: "REMOVE SK",
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("UpdateItem REMOVE SK got %v, want ErrValidation", err)
	}

	// Schemaless UpdateItem attempting to mutate key attribute from in.Key must return ErrValidation.
	if err := c.PutItem(ctx, "KeyGuardSchemaless", awsdynamodb.Item{
		"pk": awsdynamodb.StringAV("U1"),
		"sk": awsdynamodb.StringAV("S1"),
	}, ""); err != nil {
		t.Fatalf("PutItem schemaless: %v", err)
	}
	if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
		TableName:                 "KeyGuardSchemaless",
		Key:                       awsdynamodb.Item{"pk": awsdynamodb.StringAV("U1"), "sk": awsdynamodb.StringAV("S1")},
		UpdateExpression:          "SET pk = :x",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":x": awsdynamodb.StringAV("U2")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("schemaless UpdateItem SET pk = :x got %v, want ErrValidation", err)
	}

	// Scan FilterExpression referencing key attributes with known TableSchema succeeds.
	scanOut, err := c.Scan(ctx, awsdynamodb.ScanInput{
		TableName:                 "KeyGuard",
		FilterExpression:          "PK = :pk AND SK = :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("S2")},
	})
	if err != nil {
		t.Fatalf("Scan with key FilterExpression: %v", err)
	}
	if scanOut.Count != 1 || *scanOut.Items[0]["SK"].S != "S2" {
		t.Fatalf("Scan with key FilterExpression = %+v, want [S2]", scanOut)
	}

	// Query FilterExpression referencing key attributes still fails with ErrValidation.
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "KeyGuard",
		KeyConditionExpression:    "PK = :pk",
		FilterExpression:          "SK = :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1"), ":sk": awsdynamodb.StringAV("S2")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Query with key FilterExpression got %v, want ErrValidation", err)
	}
}

func TestQueryMixedPlainAndXCursorResidualLimitBoundaries(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		sks  []string
		fwd  bool
		want []string
	}{
		{
			name: "Mixed5Plus1_Asc",
			sks:  []string{"a", "b", "c", "d", "e", "f/1"},
			fwd:  true,
			want: []string{"a", "b", "c", "d", "e", "f/1"},
		},
		{
			name: "Mixed5Plus1_Desc",
			sks:  []string{"a", "b", "c", "d", "e", "f/1"},
			fwd:  false,
			want: []string{"f/1", "e", "d", "c", "b", "a"},
		},
		{
			name: "Mixed3Plus3_Interleaved_Asc",
			sks:  []string{"a", "b/1", "c", "d/1", "e", "f/1"},
			fwd:  true,
			want: []string{"a", "b/1", "c", "d/1", "e", "f/1"},
		},
		{
			name: "Mixed3Plus3_Interleaved_Desc",
			sks:  []string{"a", "b/1", "c", "d/1", "e", "f/1"},
			fwd:  false,
			want: []string{"f/1", "e", "d/1", "c", "b/1", "a"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pb := newPushdownMemBackend()
			maxDocs := 5
			c, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
				ProjectID:           "p",
				Backend:             pb,
				MaxResidualScanDocs: &maxDocs,
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer func() { _ = c.Close() }()

			for _, sk := range tc.sks {
				if err := c.PutItem(ctx, "MixedTbl", awsdynamodb.Item{
					"PK": awsdynamodb.StringAV("U1"),
					"SK": awsdynamodb.StringAV(sk),
				}, ""); err != nil {
					t.Fatalf("PutItem %s: %v", sk, err)
				}
			}

			p1, err := c.Query(ctx, awsdynamodb.QueryInput{
				TableName:                 "MixedTbl",
				KeyConditionExpression:    "PK = :pk",
				ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
				Limit:                     intPtr(5),
				ScanIndexForward:          boolPtr(tc.fwd),
			})
			if err != nil {
				t.Fatalf("page1 Query(Limit=5, Max=5): %v", err)
			}
			if p1.Count != 5 || p1.LastEvaluatedKey == nil {
				t.Fatalf("page1 = Count:%d LEK:%v, want Count=5 and non-nil LEK", p1.Count, p1.LastEvaluatedKey)
			}

			p2, err := c.Query(ctx, awsdynamodb.QueryInput{
				TableName:                 "MixedTbl",
				KeyConditionExpression:    "PK = :pk",
				ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
				ExclusiveStartKey:         p1.LastEvaluatedKey,
				Limit:                     intPtr(5),
				ScanIndexForward:          boolPtr(tc.fwd),
			})
			if err != nil {
				t.Fatalf("page2 Query: %v", err)
			}
			if p2.Count != 1 || p2.LastEvaluatedKey != nil {
				t.Fatalf("page2 = Count:%d LEK:%v, want Count=1 and nil LEK", p2.Count, p2.LastEvaluatedKey)
			}

			var got []string
			for _, it := range append(p1.Items, p2.Items...) {
				got = append(got, *it["SK"].S)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got SKs = %v, want %v", got, tc.want)
			}
		})
	}

	// Preserve strict enforcement when totalRawRead > MaxResidualScanDocs+1 or Limit==0 / Limit>Max.
	pb := newPushdownMemBackend()
	maxDocs := 5
	c, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pb,
		MaxResidualScanDocs: &maxDocs,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	for _, sk := range []string{"a", "b", "c", "d", "e", "f/1", "g/1"} {
		if err := c.PutItem(ctx, "MixedOver", awsdynamodb.Item{
			"PK": awsdynamodb.StringAV("U1"),
			"SK": awsdynamodb.StringAV(sk),
		}, ""); err != nil {
			t.Fatalf("PutItem %s: %v", sk, err)
		}
	}
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "MixedOver",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
		Limit:                     intPtr(5),
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("5 plain + 2 ~x~ with Limit=5 Max=5 got %v, want ErrValidation", err)
	}
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "MixedOver",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Limit=nil on 7 items Max=5 got %v, want ErrValidation", err)
	}
	if _, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "MixedOver",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.StringAV("U1")},
		Limit:                     intPtr(6),
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("Limit=6 > Max=5 got %v, want ErrValidation", err)
	}
}

func TestSchemalessASTDetectionAliasesAndLiterals(t *testing.T) {
	ctx := context.Background()
	pb := newPushdownMemBackend()
	maxDocs := 3
	c, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pb,
		MaxResidualScanDocs: &maxDocs,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	// 1. PartiQL UPDATE on PK-only table where literal 'SK' appears in SET value.
	if err := c.PutItem(ctx, "PKPlainLit", awsdynamodb.Item{
		"PK":   awsdynamodb.StringAV("U1"),
		"note": awsdynamodb.StringAV("old"),
	}, ""); err != nil {
		t.Fatalf("PutItem PKPlainLit: %v", err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "PKPlainLit" SET note = 'SK' WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1")},
	}); err != nil {
		t.Fatalf("ExecuteStatement UPDATE with literal 'SK': %v", err)
	}
	gotItem, err := c.GetItem(ctx, "PKPlainLit", awsdynamodb.Item{"PK": awsdynamodb.StringAV("U1")})
	if err != nil || gotItem == nil || *gotItem["note"].S != "SK" {
		t.Fatalf("GetItem after UPDATE = %+v err=%v, want note='SK'", gotItem, err)
	}

	// PartiQL INSERT on PK-only table with literal 'SK' in value.
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement: `INSERT INTO "PKPlainLit" VALUE {'PK': 'U2', 'note': 'SK'}`,
	}); err != nil {
		t.Fatalf("ExecuteStatement INSERT with literal 'SK': %v", err)
	}
	gotU2, err := c.GetItem(ctx, "PKPlainLit", awsdynamodb.Item{"PK": awsdynamodb.StringAV("U2")})
	if err != nil || gotU2 == nil || *gotU2["note"].S != "SK" {
		t.Fatalf("GetItem U2 = %+v err=%v, want note='SK'", gotU2, err)
	}

	// 2. PartiQL SELECT on lowercase pk+sk table where literal 'PK' appears in WHERE (must not trigger full-table scan).
	for i := range 5 {
		pk := fmt.Sprintf("U%d", i)
		if err := c.PutItem(ctx, "LowerBigLit", awsdynamodb.Item{
			"pk": awsdynamodb.StringAV(pk),
			"sk": awsdynamodb.StringAV("S1"),
		}, ""); err != nil {
			t.Fatalf("PutItem LowerBigLit: %v", err)
		}
		if _, err := c.UpdateItem(ctx, awsdynamodb.UpdateItemInput{
			TableName:                 "LowerBigLit",
			Key:                       awsdynamodb.Item{"pk": awsdynamodb.StringAV(pk), "sk": awsdynamodb.StringAV("S1")},
			UpdateExpression:          "SET note = :n",
			ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":n": awsdynamodb.StringAV("PK")},
		}); err != nil {
			t.Fatalf("UpdateItem LowerBigLit: %v", err)
		}
	}
	selOut, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "LowerBigLit" WHERE pk = ? AND note = 'PK'`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U2")},
	})
	if err != nil || len(selOut.Items) != 1 || *selOut.Items[0]["pk"].S != "U2" {
		t.Fatalf("ExecuteStatement LowerBigLit = %+v err=%v, want [U2]", selOut, err)
	}

	// 3. Schemaless Query using #k -> pk, :PK placeholder, and :SK placeholder on PK-only table.
	if err := c.PutItem(ctx, "LowerOnlyAlias", awsdynamodb.Item{
		"pk": awsdynamodb.StringAV("K1"),
	}, ""); err != nil {
		t.Fatalf("PutItem LowerOnlyAlias: %v", err)
	}
	qAlias, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "LowerOnlyAlias",
		KeyConditionExpression:    "#k = :v",
		ExpressionAttributeNames:  map[string]string{"#k": "pk"},
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":v": awsdynamodb.StringAV("K1")},
	})
	if err != nil || qAlias.Count != 1 || *qAlias.Items[0]["pk"].S != "K1" {
		t.Fatalf("Query #k=:v = %+v err=%v", qAlias, err)
	}

	qPlaceholderPK, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "LowerOnlyAlias",
		KeyConditionExpression:    "pk = :PK",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":PK": awsdynamodb.StringAV("K1")},
	})
	if err != nil || qPlaceholderPK.Count != 1 || *qPlaceholderPK.Items[0]["pk"].S != "K1" {
		t.Fatalf("Query pk=:PK = %+v err=%v", qPlaceholderPK, err)
	}

	qPlaceholderSK, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "PKPlainLit",
		KeyConditionExpression:    "PK = :SK",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":SK": awsdynamodb.StringAV("U1")},
	})
	if err != nil || qPlaceholderSK.Count != 1 || *qPlaceholderSK.Items[0]["PK"].S != "U1" {
		t.Fatalf("Query PK=:SK = %+v err=%v", qPlaceholderSK, err)
	}
}

func TestSchemalessNonStringPKOnlyAndCompositeQueries(t *testing.T) {
	ctx := context.Background()
	pb := newPushdownMemBackend()
	maxDocs := 1
	c, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:           "p",
		Backend:             pb,
		MaxResidualScanDocs: &maxDocs,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	// 1. Numeric PK-only table (uppercase PK).
	if err := c.PutItem(ctx, "PKNumOnly", awsdynamodb.Item{
		"PK": awsdynamodb.NumAV("42"),
		"v":  awsdynamodb.StringAV("forty-two"),
	}, ""); err != nil {
		t.Fatalf("PutItem PKNumOnly: %v", err)
	}
	if err := c.PutItem(ctx, "PKNumOnly", awsdynamodb.Item{
		"PK": awsdynamodb.NumAV("99"),
		"v":  awsdynamodb.StringAV("ninety-nine"),
	}, ""); err != nil {
		t.Fatalf("PutItem PKNumOnly 99: %v", err)
	}
	qNum, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "PKNumOnly",
		KeyConditionExpression:    "PK = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.NumAV("42")},
	})
	if err != nil || qNum.Count != 1 || *qNum.Items[0]["v"].S != "forty-two" {
		t.Fatalf("Query PKNumOnly = %+v err=%v", qNum, err)
	}
	pqlSel, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement: `SELECT * FROM "PKNumOnly" WHERE PK = 42`,
	})
	if err != nil || len(pqlSel.Items) != 1 || *pqlSel.Items[0]["v"].S != "forty-two" {
		t.Fatalf("ExecuteStatement SELECT PKNumOnly = %+v err=%v", pqlSel, err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "PKNumOnly" SET v = 'updated-42' WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.NumAV("42")},
	}); err != nil {
		t.Fatalf("ExecuteStatement UPDATE PKNumOnly: %v", err)
	}
	gotNum, err := c.GetItem(ctx, "PKNumOnly", awsdynamodb.Item{"PK": awsdynamodb.NumAV("42")})
	if err != nil || gotNum == nil || *gotNum["v"].S != "updated-42" {
		t.Fatalf("GetItem after PartiQL UPDATE PKNumOnly = %+v err=%v", gotNum, err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `DELETE FROM "PKNumOnly" WHERE PK = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.NumAV("42")},
	}); err != nil {
		t.Fatalf("ExecuteStatement DELETE PKNumOnly: %v", err)
	}
	afterDel, err := c.GetItem(ctx, "PKNumOnly", awsdynamodb.Item{"PK": awsdynamodb.NumAV("42")})
	if err != nil || afterDel != nil {
		t.Fatalf("GetItem after PartiQL DELETE PKNumOnly = %+v err=%v, want nil", afterDel, err)
	}

	// 2. Binary PK-only table (lowercase pk).
	binKey := awsdynamodb.BytesAV([]byte{0xde, 0xad, 0xbe, 0xef})
	if err := c.PutItem(ctx, "pkBinOnly", awsdynamodb.Item{"pk": binKey}, ""); err != nil {
		t.Fatalf("PutItem pkBinOnly: %v", err)
	}
	qBin, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "pkBinOnly",
		KeyConditionExpression:    "pk = :pk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": binKey},
	})
	if err != nil || qBin.Count != 1 {
		t.Fatalf("Query pkBinOnly = %+v err=%v", qBin, err)
	}
	pqlBin, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `SELECT * FROM "pkBinOnly" WHERE pk = ?`,
		Parameters: []awsdynamodb.AttributeValue{binKey},
	})
	if err != nil || len(pqlBin.Items) != 1 {
		t.Fatalf("ExecuteStatement pkBinOnly = %+v err=%v", pqlBin, err)
	}

	// 3. Numeric PK + Numeric SK schemaless Query & ExecuteStatement.
	if err := c.PutItem(ctx, "NumPKSK", awsdynamodb.Item{
		"PK": awsdynamodb.NumAV("7"),
		"SK": awsdynamodb.NumAV("100"),
	}, ""); err != nil {
		t.Fatalf("PutItem NumPKSK: %v", err)
	}
	qComp, err := c.Query(ctx, awsdynamodb.QueryInput{
		TableName:                 "NumPKSK",
		KeyConditionExpression:    "PK = :pk AND SK = :sk",
		ExpressionAttributeValues: map[string]awsdynamodb.AttributeValue{":pk": awsdynamodb.NumAV("7"), ":sk": awsdynamodb.NumAV("100")},
	})
	if err != nil || qComp.Count != 1 {
		t.Fatalf("Query NumPKSK = %+v err=%v", qComp, err)
	}
	pqlComp, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement: `SELECT * FROM "NumPKSK" WHERE PK = 7 AND SK = 100`,
	})
	if err != nil || len(pqlComp.Items) != 1 {
		t.Fatalf("ExecuteStatement NumPKSK = %+v err=%v", pqlComp, err)
	}
}

func TestPartiQLUpdateRejectsPrimaryKeyMutation(t *testing.T) {
	ctx := context.Background()
	pb := newPushdownMemBackend()
	schema := ddbcore.TableSchema{
		Name: "LowerTblGuard",
		PK:   ddbcore.KeyAttr{Name: "pk", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "sk", Type: "S"},
	}
	c, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID:    "p",
		Backend:      pb,
		TableSchemas: map[string]ddbcore.TableSchema{"LowerTblGuard": schema},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.PutItem(ctx, "LowerTblGuard", awsdynamodb.Item{
		"pk":   awsdynamodb.StringAV("U1"),
		"sk":   awsdynamodb.StringAV("S1"),
		"note": awsdynamodb.StringAV("orig"),
		"meta": awsdynamodb.MapAV(map[string]awsdynamodb.AttributeValue{"pk": awsdynamodb.StringAV("inner")}),
	}, ""); err != nil {
		t.Fatalf("PutItem LowerTblGuard: %v", err)
	}

	// Mutating PK or SK in PartiQL UPDATE must fail with ErrValidation.
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "LowerTblGuard" SET pk = 'U2' WHERE pk = ? AND sk = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S1")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("PartiQL UPDATE SET pk got %v, want ErrValidation", err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "LowerTblGuard" REMOVE sk WHERE pk = ? AND sk = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S1")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("PartiQL UPDATE REMOVE sk got %v, want ErrValidation", err)
	}
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "LowerTblGuard" SET pk.sub = 'x' WHERE pk = ? AND sk = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S1")},
	}); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("PartiQL UPDATE SET pk.sub got %v, want ErrValidation", err)
	}

	// Nested non-key attribute named meta.pk is allowed.
	if _, err := c.ExecuteStatement(ctx, awsdynamodb.ExecuteStatementInput{
		Statement:  `UPDATE "LowerTblGuard" SET meta.pk = 'updated-inner' SET note = 'ok' WHERE pk = ? AND sk = ?`,
		Parameters: []awsdynamodb.AttributeValue{awsdynamodb.StringAV("U1"), awsdynamodb.StringAV("S1")},
	}); err != nil {
		t.Fatalf("PartiQL UPDATE SET meta.pk: %v", err)
	}
	got, err := c.GetItem(ctx, "LowerTblGuard", awsdynamodb.Item{"pk": awsdynamodb.StringAV("U1"), "sk": awsdynamodb.StringAV("S1")})
	if err != nil || got == nil || *got["pk"].S != "U1" || *got["note"].S != "ok" || *got["meta"].M["pk"].S != "updated-inner" {
		t.Fatalf("GetItem after allowed PartiQL UPDATE = %+v err=%v", got, err)
	}
}
