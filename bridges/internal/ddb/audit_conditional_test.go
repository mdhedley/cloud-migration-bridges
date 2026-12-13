package ddb

import (
	"context"
	"net/http"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
)

func TestPutItemFailedConditionLogsPostConditionErrorDecision(t *testing.T) {
	store := nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })

	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	handler := NewHandler(store, NewDefaultCatalog(), Config{
		BridgeName:         "aws-dynamodb",
		TerraformModule:    "//terraform/modules/aws-dynamodb",
		SchemaMode:         codec.SchemaModeBilingualNative,
		AdvertisedEndpoint: "127.0.0.1:8081",
	})

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName:   "aws-dynamodb",
			ListenAddr:   "127.0.0.1:0",
			AuthMode:     auth.AuthModeWorkloadPassthrough,
			GCPProjectID: "test-project",
			SchemaMode:   codec.SchemaModeBilingualNative,
			CPGuard: cpguard.Config{
				AutoProvisionDev: true,
				BridgeName:       "aws-dynamodb",
				TerraformModule:  "//terraform/modules/aws-dynamodb",
			},
		},
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       "firestore",
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })

	// 1. First PutItem with attribute_not_exists(PK) succeeds -> 200 OK + ALLOW DATA_WRITE.
	rr1 := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName":           "Orders",
		"ConditionExpression": "attribute_not_exists(PK)",
		"Item": map[string]any{
			"PK": map[string]any{"S": "order-1"},
			"SK": map[string]any{"S": "v1"},
		},
	})
	if rr1.Code != http.StatusOK {
		t.Fatalf("first PutItem status = %d, want 200 (body=%s)", rr1.Code, rr1.Body.String())
	}

	// 2. Duplicate conditional PutItem fails -> 400 ConditionalCheckFailedException + ERROR DATA_WRITE (never ALLOW).
	rr2 := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName":           "Orders",
		"ConditionExpression": "attribute_not_exists(PK)",
		"Item": map[string]any{
			"PK": map[string]any{"S": "order-1"},
			"SK": map[string]any{"S": "v1"},
		},
	})
	if rr2.Code != http.StatusBadRequest {
		t.Fatalf("second PutItem status = %d, want 400 (body=%s)", rr2.Code, rr2.Body.String())
	}

	recs := sink.Records()
	if len(recs) != 2 {
		t.Fatalf("expected 2 audit records, got %d (%+v)", len(recs), recs)
	}
	if recs[0].Decision != audit.DecisionAllow || recs[0].Category != audit.CategoryDataWrite {
		t.Fatalf("first PutItem audit = %+v, want ALLOW DATA_WRITE", recs[0])
	}
	if recs[1].Decision != audit.DecisionError || recs[1].Category != audit.CategoryDataWrite || recs[1].ErrorCode != "ConditionalCheckFailedException" {
		t.Fatalf("failed conditional PutItem audit = %+v, want ERROR DATA_WRITE ConditionalCheckFailedException", recs[1])
	}
}
