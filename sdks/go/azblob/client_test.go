package azblob

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCRC64NVMEGoldenAndLeases(t *testing.T) {
	if got := CRC64NVMEAzureBase64([]byte("hello-gcp-bridge")); got != "z+QzxxH3fnY=" {
		t.Fatalf("CRC64NVMEAzureBase64 = %q, want z+QzxxH3fnY=", got)
	}
	lease := NewLeaseHandle("")
	id, err := lease.Acquire(30)
	if err != nil || id == "" {
		t.Fatalf("Acquire failed: %v", err)
	}
	if _, err := lease.Acquire(30); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict, got %v", err)
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
}

func TestClientActorPropagationAndErrorMapping(t *testing.T) {
	native, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()

	c, err := NewClient(native)
	if err != nil {
		t.Fatal(err)
	}
	scoped := c.ForAuditActor(core.AuditActor{Actor: "alice@corp.com", OIDCToken: "secret-oidc"})
	if scoped.Native() != native {
		t.Fatal("Native() mismatch")
	}
	if got := fmt.Sprintf("%+v", scoped.base); contains(got, "secret-oidc") {
		t.Fatalf("leaked OIDCToken in BridgeClient: %s", got)
	}
	if err := scoped.ValidatePageRange(0, 100); !errors.Is(err, ErrInvalidPageRange) {
		t.Fatalf("expected ErrInvalidPageRange, got %v", err)
	}

	// Transient gRPC Unavailable must NOT be swallowed as ErrBlobNotFound.
	unavail := status.Error(codes.Unavailable, "transient")
	mapped := MapError(unavail, true)
	if errors.Is(mapped, ErrBlobNotFound) || !errors.Is(mapped, ErrServiceBusy) {
		t.Fatalf("expected ErrServiceBusy, got %v", mapped)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && stringIndex(s, sub) >= 0
}

func stringIndex(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
