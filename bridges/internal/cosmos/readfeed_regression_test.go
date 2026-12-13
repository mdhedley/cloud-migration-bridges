package cosmos

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

func TestReadFeedPropagatesDecodeErrorAndBackendLSN(t *testing.T) {
	p, h, store := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// 1. Seed documents directly into the backend store (simulating another replica writing)
	// so h.currentLSN() is still 0 while backend documents carry LSN > 0.
	var wantLSN int64
	for i := 1; i <= 3; i++ {
		saved, err := store.Put(context.Background(), &nosqlstore.Document{
			Collection: "orders",
			ID:         CosmosDocID("p1", fmt.Sprintf("doc-%d", i)),
			Fields: map[string]any{
				"id":   fmt.Sprintf("doc-%d", i),
				"pk":   "p1",
				"name": "valid",
			},
			UpdateTime: time.Now().UTC(),
		}, nosqlstore.Precondition{})
		if err != nil {
			t.Fatalf("Put valid doc %d: %v", i, err)
		}
		if saved.LSN > wantLSN {
			wantLSN = saved.LSN
		}
	}
	if wantLSN <= 0 {
		t.Fatalf("expected backend store to assign positive LSN, got %d", wantLSN)
	}
	if h.currentLSN() != 0 {
		t.Fatalf("expected local handler LSN to start at 0, got %d", h.currentLSN())
	}

	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8082/dbs/shop/colls/orders/docs", nil)
	req.Header.Set("x-ms-version", "2020-07-15")
	req.Header.Set("x-ms-documentdb-partitionkey", `["p1"]`)
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("ReadFeed valid status = %d, want 200 (body=%s)", rr.Code, rr.Body.String())
	}
	wantToken := FormatCosmosSessionToken(wantLSN)
	if got := rr.Header().Get("x-ms-session-token"); got != wantToken {
		t.Fatalf("x-ms-session-token = %q, want %q (backend LSN)", got, wantToken)
	}
	if h.currentLSN() != wantLSN {
		t.Fatalf("handler LSN after ReadFeed = %d, want %d", h.currentLSN(), wantLSN)
	}

	// 2. Seed a corrupted document whose overflow chunk count exceeds maxOverflowChunks (undecodable).
	if _, err := store.Put(context.Background(), &nosqlstore.Document{
		Collection: "orders",
		ID:         CosmosDocID("p1", "doc-corrupt"),
		Fields: map[string]any{
			"id":               "doc-corrupt",
			"pk":               "p1",
			overflowCountField: int64(2000),
		},
		UpdateTime: time.Now().UTC(),
	}, nosqlstore.Precondition{}); err != nil {
		t.Fatalf("Put corrupt doc: %v", err)
	}

	req2 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8082/dbs/shop/colls/orders/docs", nil)
	req2.Header.Set("x-ms-version", "2020-07-15")
	req2.Header.Set("x-ms-documentdb-partitionkey", `["p1"]`)
	rr2 := httptest.NewRecorder()
	p.ServeHTTP(rr2, req2)
	if rr2.Code < http.StatusInternalServerError {
		t.Fatalf("ReadFeed with undecodable doc status = %d, want >= 500 error (must not silently drop; body=%s)", rr2.Code, rr2.Body.String())
	}
}
