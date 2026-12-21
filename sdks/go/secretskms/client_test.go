package secretskms

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type recordingSecretsKMSServer struct {
	secretmanagerpb.UnimplementedSecretManagerServiceServer
	kmspb.UnimplementedKeyManagementServiceServer

	mu          sync.Mutex
	reasons     map[string][]string
	denySecrets map[string]bool
}

func newRecordingSecretsKMSServer() *recordingSecretsKMSServer {
	return &recordingSecretsKMSServer{
		reasons:     make(map[string][]string),
		denySecrets: make(map[string]bool),
	}
}

func (s *recordingSecretsKMSServer) record(ctx context.Context, op string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		s.reasons[op] = append(s.reasons[op], md.Get("x-goog-request-reason")...)
	}
}

func (s *recordingSecretsKMSServer) AccessSecretVersion(ctx context.Context, req *secretmanagerpb.AccessSecretVersionRequest) (*secretmanagerpb.AccessSecretVersionResponse, error) {
	s.record(ctx, "AccessSecretVersion")
	s.mu.Lock()
	denied := s.denySecrets[req.GetName()]
	s.mu.Unlock()
	if denied {
		return nil, status.Error(codes.PermissionDenied, "iam denied")
	}
	return &secretmanagerpb.AccessSecretVersionResponse{
		Name:    req.GetName(),
		Payload: &secretmanagerpb.SecretPayload{Data: []byte("server-secret-val")},
	}, nil
}

func (s *recordingSecretsKMSServer) DeleteSecret(ctx context.Context, _ *secretmanagerpb.DeleteSecretRequest) (*emptypb.Empty, error) {
	s.record(ctx, "DeleteSecret")
	return &emptypb.Empty{}, nil
}

func (s *recordingSecretsKMSServer) Encrypt(ctx context.Context, req *kmspb.EncryptRequest) (*kmspb.EncryptResponse, error) {
	s.record(ctx, "Encrypt")
	return &kmspb.EncryptResponse{Name: req.GetName(), Ciphertext: []byte("ct")}, nil
}

func (s *recordingSecretsKMSServer) Decrypt(ctx context.Context, req *kmspb.DecryptRequest) (*kmspb.DecryptResponse, error) {
	s.record(ctx, "Decrypt")
	return &kmspb.DecryptResponse{Plaintext: []byte("pt")}, nil
}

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

func TestClientIAMDelegationAuditHeadersAndTransientErrors(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	rec := newRecordingSecretsKMSServer()
	rec.denySecrets["projects/test-project/secrets/restricted/versions/latest"] = true
	secretmanagerpb.RegisterSecretManagerServiceServer(srv, rec)
	kmspb.RegisterKeyManagementServiceServer(srv, rec)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	ctx := context.Background()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	sm, err := secretmanager.NewClient(ctx, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	kc, err := kms.NewKeyManagementClient(ctx, option.WithGRPCConn(conn))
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

	// Principals with substrings like "denied" or non-matching tenant names are authorized by server IAM, not client-side.
	caller := c.ForAuditActor(core.AuditActor{Actor: "tenant-analytics-denied@corp.com"})
	val, err := caller.GetSecretValue(ctx, "e2e/tenant-a-secret")
	if err != nil || val != "server-secret-val" {
		t.Fatalf("expected server IAM allow to succeed, got val=%q err=%v", val, err)
	}
	if _, err := caller.GetSecretValue(ctx, "restricted"); !errors.Is(err, ErrDenied) {
		t.Fatalf("expected server PermissionDenied to map to ErrDenied, got %v", err)
	}
	if _, err := caller.DeleteSecret(ctx, "e2e/tenant-a-secret", true, nil); err != nil {
		t.Fatalf("DeleteSecret failed: %v", err)
	}
	keyName := "projects/test-project/locations/global/keyRings/r/cryptoKeys/k"
	ct, err := caller.KMSEncrypt(ctx, keyName, []byte("pt"), map[string]string{"a": "1"})
	if err != nil {
		t.Fatalf("KMSEncrypt failed: %v", err)
	}
	if _, err := caller.KMSDecrypt(ctx, ct, map[string]string{"a": "1"}); err != nil {
		t.Fatalf("KMSDecrypt failed: %v", err)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, op := range []string{"AccessSecretVersion", "DeleteSecret", "Encrypt", "Decrypt"} {
		vals := rec.reasons[op]
		if len(vals) == 0 || !strings.Contains(vals[0], "tenant-analytics-denied@corp.com") {
			t.Fatalf("expected x-goog-request-reason on %s with actor, got %v", op, vals)
		}
	}
	if mapped := MapError(status.Error(codes.Unavailable, "down")); errors.Is(mapped, ErrNotFound) || !errors.Is(mapped, ErrBusy) {
		t.Fatalf("expected ErrBusy, got %v", mapped)
	}
}
