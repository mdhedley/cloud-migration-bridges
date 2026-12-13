package secretskms

import (
	"context"
	"errors"
	"testing"
	"time"

	kms "cloud.google.com/go/kms/apiv1"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCanonicalAADGKMSAndPrincipalCache(t *testing.T) {
	a1, _ := CanonicalAAD(map[string]string{"z": "2", "a": "1"})
	a2, _ := CanonicalAAD(map[string]string{"a": "1", "z": "2"})
	if string(a1) != `{"a":"1","z":"2"}` || string(a1) != string(a2) {
		t.Fatalf("AAD mismatch: %q vs %q", a1, a2)
	}

	wrapped := WrapGKMS("k1", []byte("ct"))
	k, ct, err := UnwrapGKMS(wrapped)
	if err != nil || k != "k1" || string(ct) != "ct" {
		t.Fatalf("UnwrapGKMS mismatch: k=%q ct=%q err=%v", k, ct, err)
	}
	if _, _, err := UnwrapGKMS([]byte("bad")); !errors.Is(err, ErrBadCipher) {
		t.Fatalf("expected ErrBadCipher, got %v", err)
	}

	cache := NewPrincipalCache(make([]byte, 32), time.Minute)
	cache.Set("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT", "val-a")
	if v, ok := cache.Get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"); !ok || v != "val-a" {
		t.Fatalf("expected warm hit for tenant-a")
	}
	if _, ok := cache.Get("tenant-b@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"); ok {
		t.Fatalf("cache must be isolated across principals")
	}
	cache.InvalidateResource("secretsmanager", "e2e/tenant-a-secret")
	if _, ok := cache.Get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"); ok {
		t.Fatalf("cache entry should be invalidated")
	}
}

func TestClientACLAndTransientErrors(t *testing.T) {
	ctx := context.Background()
	sm, err := secretmanager.NewClient(ctx, option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	kc, err := kms.NewKeyManagementClient(ctx, option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()

	c, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := NewClient(sm, kc, "", nil); err == nil {
		t.Fatal("expected error when projectID and env vars are empty")
	}
	denied := c.ForAuditActor(core.AuditActor{Actor: "tenant-b-denied@corp.com"})
	if _, err := denied.GetSecretValue(ctx, "e2e/tenant-a-secret"); !errors.Is(err, ErrDenied) {
		t.Fatalf("expected ErrDenied, got %v", err)
	}
	if mapped := MapError(status.Error(codes.Unavailable, "down")); errors.Is(mapped, ErrNotFound) || !errors.Is(mapped, ErrBusy) {
		t.Fatalf("expected ErrBusy, got %v", mapped)
	}
}
