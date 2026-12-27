package secretskms

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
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
	"google.golang.org/protobuf/types/known/timestamppb"
)

type storedSecret struct {
	labels     map[string]string
	expireTime *time.Time
	versions   [][]byte
}

type statefulSecretsKMSServer struct {
	secretmanagerpb.UnimplementedSecretManagerServiceServer
	kmspb.UnimplementedKeyManagementServiceServer

	mu                sync.Mutex
	reasons           map[string][]string
	denySecrets       map[string]bool
	denyUpdateSecrets map[string]bool
	secrets           map[string]*storedSecret
	signingKey        *ecdsa.PrivateKey
	signAlgs          []string
}

func newStatefulSecretsKMSServer(t *testing.T) *statefulSecretsKMSServer {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &statefulSecretsKMSServer{
		reasons:           make(map[string][]string),
		denySecrets:       make(map[string]bool),
		denyUpdateSecrets: make(map[string]bool),
		secrets:           make(map[string]*storedSecret),
		signingKey:        priv,
	}
}

func (s *statefulSecretsKMSServer) record(ctx context.Context, op string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		s.reasons[op] = append(s.reasons[op], md.Get("x-goog-request-reason")...)
	}
}

func cloneStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (s *statefulSecretsKMSServer) CreateSecret(ctx context.Context, req *secretmanagerpb.CreateSecretRequest) (*secretmanagerpb.Secret, error) {
	s.record(ctx, "CreateSecret")
	fullName := req.GetParent() + "/secrets/" + req.GetSecretId()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.secrets[fullName]; exists {
		return nil, status.Error(codes.AlreadyExists, "secret already exists")
	}
	labels := cloneStringMap(req.GetSecret().GetLabels())
	s.secrets[fullName] = &storedSecret{labels: labels}
	return &secretmanagerpb.Secret{Name: fullName, Labels: cloneStringMap(labels)}, nil
}

func (s *statefulSecretsKMSServer) GetSecret(ctx context.Context, req *secretmanagerpb.GetSecretRequest) (*secretmanagerpb.Secret, error) {
	s.record(ctx, "GetSecret")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denySecrets[req.GetName()] {
		return nil, status.Error(codes.PermissionDenied, "iam denied")
	}
	sec, ok := s.secrets[req.GetName()]
	if !ok {
		return nil, status.Error(codes.NotFound, "secret not found")
	}
	pb := &secretmanagerpb.Secret{
		Name:   req.GetName(),
		Labels: cloneStringMap(sec.labels),
	}
	if sec.expireTime != nil {
		pb.Expiration = &secretmanagerpb.Secret_ExpireTime{ExpireTime: timestamppb.New(*sec.expireTime)}
	}
	return pb, nil
}

func (s *statefulSecretsKMSServer) UpdateSecret(ctx context.Context, req *secretmanagerpb.UpdateSecretRequest) (*secretmanagerpb.Secret, error) {
	s.record(ctx, "UpdateSecret")
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetSecret().GetName()
	if s.denyUpdateSecrets[name] {
		return nil, status.Error(codes.PermissionDenied, "iam update denied")
	}
	sec, ok := s.secrets[name]
	if !ok {
		return nil, status.Error(codes.NotFound, "secret not found")
	}
	for _, path := range req.GetUpdateMask().GetPaths() {
		switch path {
		case "labels":
			sec.labels = cloneStringMap(req.GetSecret().GetLabels())
		case "expire_time":
			if req.GetSecret().GetExpireTime() != nil {
				et := req.GetSecret().GetExpireTime().AsTime()
				sec.expireTime = &et
			} else {
				sec.expireTime = nil
			}
		}
	}
	return &secretmanagerpb.Secret{Name: name, Labels: cloneStringMap(sec.labels)}, nil
}

func (s *statefulSecretsKMSServer) AddSecretVersion(ctx context.Context, req *secretmanagerpb.AddSecretVersionRequest) (*secretmanagerpb.SecretVersion, error) {
	s.record(ctx, "AddSecretVersion")
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, ok := s.secrets[req.GetParent()]
	if !ok {
		return nil, status.Error(codes.NotFound, "secret not found")
	}
	payload := append([]byte(nil), req.GetPayload().GetData()...)
	sec.versions = append(sec.versions, payload)
	verName := fmt.Sprintf("%s/versions/%d", req.GetParent(), len(sec.versions))
	return &secretmanagerpb.SecretVersion{
		Name:  verName,
		State: secretmanagerpb.SecretVersion_ENABLED,
	}, nil
}

func (s *statefulSecretsKMSServer) ListSecretVersions(ctx context.Context, req *secretmanagerpb.ListSecretVersionsRequest) (*secretmanagerpb.ListSecretVersionsResponse, error) {
	s.record(ctx, "ListSecretVersions")
	s.mu.Lock()
	defer s.mu.Unlock()
	sec, ok := s.secrets[req.GetParent()]
	if !ok {
		return nil, status.Error(codes.NotFound, "secret not found")
	}
	out := make([]*secretmanagerpb.SecretVersion, 0, len(sec.versions))
	for i := range sec.versions {
		out = append(out, &secretmanagerpb.SecretVersion{
			Name:  fmt.Sprintf("%s/versions/%d", req.GetParent(), i+1),
			State: secretmanagerpb.SecretVersion_ENABLED,
		})
	}
	return &secretmanagerpb.ListSecretVersionsResponse{
		Versions:  out,
		TotalSize: int32(len(out)),
	}, nil
}

func (s *statefulSecretsKMSServer) AccessSecretVersion(ctx context.Context, req *secretmanagerpb.AccessSecretVersionRequest) (*secretmanagerpb.AccessSecretVersionResponse, error) {
	s.record(ctx, "AccessSecretVersion")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denySecrets[req.GetName()] {
		return nil, status.Error(codes.PermissionDenied, "iam denied")
	}
	const marker = "/versions/"
	idx := strings.LastIndex(req.GetName(), marker)
	if idx < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid version resource name")
	}
	secretName := req.GetName()[:idx]
	verRef := req.GetName()[idx+len(marker):]
	sec, ok := s.secrets[secretName]
	if !ok || len(sec.versions) == 0 {
		return nil, status.Error(codes.NotFound, "secret version not found")
	}
	var verIdx int
	if verRef == "latest" {
		verIdx = len(sec.versions) - 1
	} else {
		n, err := strconv.Atoi(verRef)
		if err != nil || n < 1 || n > len(sec.versions) {
			return nil, status.Error(codes.NotFound, "secret version not found")
		}
		verIdx = n - 1
	}
	return &secretmanagerpb.AccessSecretVersionResponse{
		Name:    fmt.Sprintf("%s/versions/%d", secretName, verIdx+1),
		Payload: &secretmanagerpb.SecretPayload{Data: append([]byte(nil), sec.versions[verIdx]...)},
	}, nil
}

func (s *statefulSecretsKMSServer) DeleteSecret(ctx context.Context, req *secretmanagerpb.DeleteSecretRequest) (*emptypb.Empty, error) {
	s.record(ctx, "DeleteSecret")
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.secrets[req.GetName()]; !ok {
		return nil, status.Error(codes.NotFound, "secret not found")
	}
	delete(s.secrets, req.GetName())
	return &emptypb.Empty{}, nil
}

func deriveKMSKey(name string) []byte {
	sum := sha256.Sum256([]byte("test-kms-key:" + name))
	return sum[:]
}

func (s *statefulSecretsKMSServer) Encrypt(ctx context.Context, req *kmspb.EncryptRequest) (*kmspb.EncryptResponse, error) {
	s.record(ctx, "Encrypt")
	block, err := aes.NewCipher(deriveKMSKey(req.GetName()))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	sealed := gcm.Seal(nonce, nonce, req.GetPlaintext(), req.GetAdditionalAuthenticatedData())
	return &kmspb.EncryptResponse{Name: req.GetName(), Ciphertext: sealed}, nil
}

func (s *statefulSecretsKMSServer) Decrypt(ctx context.Context, req *kmspb.DecryptRequest) (*kmspb.DecryptResponse, error) {
	s.record(ctx, "Decrypt")
	block, err := aes.NewCipher(deriveKMSKey(req.GetName()))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	ct := req.GetCiphertext()
	if len(ct) < gcm.NonceSize() {
		return nil, status.Error(codes.InvalidArgument, "ciphertext too short")
	}
	nonce, payload := ct[:gcm.NonceSize()], ct[gcm.NonceSize():]
	pt, err := gcm.Open(nil, nonce, payload, req.GetAdditionalAuthenticatedData())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "decryption failed")
	}
	return &kmspb.DecryptResponse{Plaintext: pt}, nil
}

func (s *statefulSecretsKMSServer) AsymmetricSign(ctx context.Context, req *kmspb.AsymmetricSignRequest) (*kmspb.AsymmetricSignResponse, error) {
	s.record(ctx, "AsymmetricSign")
	var digest []byte
	var alg string
	switch d := req.GetDigest().GetDigest().(type) {
	case *kmspb.Digest_Sha256:
		digest = d.Sha256
		alg = "SHA256"
	case *kmspb.Digest_Sha384:
		digest = d.Sha384
		alg = "SHA384"
	case *kmspb.Digest_Sha512:
		digest = d.Sha512
		alg = "SHA512"
	default:
		return nil, status.Error(codes.InvalidArgument, "missing digest")
	}
	sig, err := ecdsa.SignASN1(rand.Reader, s.signingKey, digest)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	s.mu.Lock()
	s.signAlgs = append(s.signAlgs, alg)
	s.mu.Unlock()
	return &kmspb.AsymmetricSignResponse{
		Name:      req.GetName(),
		Signature: sig,
	}, nil
}

func (s *statefulSecretsKMSServer) GetPublicKey(ctx context.Context, req *kmspb.GetPublicKeyRequest) (*kmspb.PublicKey, error) {
	s.record(ctx, "GetPublicKey")
	der, err := x509.MarshalPKIXPublicKey(&s.signingKey.PublicKey)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	return &kmspb.PublicKey{
		Name: req.GetName(),
		Pem:  string(pemBytes),
	}, nil
}

func startTestServerAndClients(t *testing.T) (*statefulSecretsKMSServer, *Client, *secretmanager.Client, *kms.KeyManagementClient) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	rec := newStatefulSecretsKMSServer(t)
	secretmanagerpb.RegisterSecretManagerServiceServer(srv, rec)
	kmspb.RegisterKeyManagementServiceServer(srv, rec)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	ctx := context.Background()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	sm, err := secretmanager.NewClient(ctx, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sm.Close() })

	kc, err := kms.NewKeyManagementClient(ctx, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kc.Close() })

	c, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	return rec, c, sm, kc
}

func TestHelpersAndAppConfigSecretID(t *testing.T) {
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

	awsName, gcpID := NormalizeSecretName("arn:aws:secretsmanager:us-east-1:123456789012:secret:/prod/db/pass-Ab12Cd")
	if awsName != "/prod/db/pass" || gcpID != "prod_--_db_--_pass" {
		t.Fatalf("NormalizeSecretName mismatch: %q %q", awsName, gcpID)
	}

	if id := AppConfigSecretID("Feature:Flags/Dark", ""); id != "appconfig_--_Feature_3a_Flags_2f_Dark__nolbl__" {
		t.Fatalf("unexpected AppConfigSecretID without label: %q", id)
	}
	if id := AppConfigSecretID("app.rate", "prod/v1"); id != "appconfig_--_app_2e_rate__lbl__prod_2f_v1" {
		t.Fatalf("unexpected AppConfigSecretID with label: %q", id)
	}
	longKey := strings.Repeat("k", 260)
	longID1 := AppConfigSecretID(longKey, "lbl-a")
	longID2 := AppConfigSecretID(longKey, "lbl-b")
	if len(longID1) > 255 || len(longID2) > 255 || longID1 == longID2 {
		t.Fatalf("expected distinct <=255-char AppConfigSecretIDs for long keys, got %d/%d", len(longID1), len(longID2))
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

func TestSecretsManagerLifecycleSoftDeleteRestoreAndAWSPREVIOUS(t *testing.T) {
	rec, c, sm, kc := startTestServerAndClients(t)
	ctx := context.Background()

	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := NewClient(sm, kc, "", nil); err == nil {
		t.Fatal("expected error when projectID and env vars are empty")
	}

	rec.mu.Lock()
	rec.denySecrets["projects/test-project/secrets/restricted/versions/latest"] = true
	rec.mu.Unlock()

	caller := c.ForAuditActor(core.AuditActor{Actor: "tenant-analytics-denied@corp.com"})

	ver1, err := caller.CreateSecret(ctx, "e2e/tenant-a-secret", "v1")
	if err != nil || ver1 != "1" {
		t.Fatalf("CreateSecret failed: ver=%q err=%v", ver1, err)
	}
	if _, err := caller.CreateSecret(ctx, "e2e/tenant-a-secret", "dup"); !errors.Is(err, ErrExists) {
		t.Fatalf("expected ErrExists on duplicate CreateSecret, got %v", err)
	}

	if val, err := caller.GetSecretValue(ctx, "e2e/tenant-a-secret"); err != nil || val != "v1" {
		t.Fatalf("GetSecretValue v1 failed: val=%q err=%v", val, err)
	}
	// Missing AWSPREVIOUS when only 1 version exists
	if _, err := caller.GetSecretValueWithOptions(ctx, "e2e/tenant-a-secret", "", "AWSPREVIOUS"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for AWSPREVIOUS with 1 version, got %v", err)
	}

	ver2, err := caller.PutSecretValue(ctx, "e2e/tenant-a-secret", "v2")
	if err != nil || ver2 != "2" {
		t.Fatalf("PutSecretValue failed: ver=%q err=%v", ver2, err)
	}
	if val, err := caller.GetSecretValue(ctx, "e2e/tenant-a-secret"); err != nil || val != "v2" {
		t.Fatalf("GetSecretValue after rotation failed: val=%q err=%v", val, err)
	}
	if prev, err := caller.GetSecretValueWithOptions(ctx, "e2e/tenant-a-secret", "", "AWSPREVIOUS"); err != nil || prev != "v1" {
		t.Fatalf("GetSecretValueWithOptions AWSPREVIOUS failed: prev=%q err=%v", prev, err)
	}

	// Soft delete must block reads/writes across ForAuditActor clones sharing clientState
	win := 7
	delAt, err := caller.DeleteSecret(ctx, "e2e/tenant-a-secret", false, &win)
	if err != nil || delAt.Before(time.Now().UTC().Add(6*24*time.Hour)) {
		t.Fatalf("soft DeleteSecret failed: delAt=%v err=%v", delAt, err)
	}
	otherActor := c.ForAuditActor(core.AuditActor{Actor: "peer@corp.com"})
	if _, err := otherActor.GetSecretValue(ctx, "e2e/tenant-a-secret"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest reading soft-deleted secret via clone, got %v", err)
	}
	if _, err := otherActor.PutSecretValue(ctx, "e2e/tenant-a-secret", "v3"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest mutating soft-deleted secret, got %v", err)
	}

	// RestoreSecret re-enables access
	if err := caller.RestoreSecret(ctx, "e2e/tenant-a-secret"); err != nil {
		t.Fatalf("RestoreSecret failed: %v", err)
	}
	if val, err := otherActor.GetSecretValue(ctx, "e2e/tenant-a-secret"); err != nil || val != "v2" {
		t.Fatalf("GetSecretValue after RestoreSecret failed: val=%q err=%v", val, err)
	}

	// Force delete removes secret completely
	if _, err := caller.DeleteSecret(ctx, "e2e/tenant-a-secret", true, nil); err != nil {
		t.Fatalf("force DeleteSecret failed: %v", err)
	}
	if _, err := caller.GetSecretValue(ctx, "e2e/tenant-a-secret"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after force delete, got %v", err)
	}
	if _, err := caller.GetSecretValue(ctx, "restricted"); !errors.Is(err, ErrDenied) {
		t.Fatalf("expected ErrDenied for restricted secret, got %v", err)
	}
}

func TestSSMParameterStoreAndColdClientSecureString(t *testing.T) {
	_, c, sm, kc := startTestServerAndClients(t)
	ctx := context.Background()

	callerA := c.ForAuditActor(core.AuditActor{Actor: "svc-a@corp.com"})
	callerB := c.ForAuditActor(core.AuditActor{Actor: "svc-b@corp.com"})

	if err := callerA.PutParameter(ctx, "/app/db/host", "db.internal", "String", false); err != nil {
		t.Fatalf("PutParameter String failed: %v", err)
	}
	if err := callerA.PutParameter(ctx, "/app/db/host", "dup", "String", false); !errors.Is(err, ErrExists) {
		t.Fatalf("expected ErrExists on non-overwrite PutParameter, got %v", err)
	}
	if err := callerA.PutParameter(ctx, "/app/db/host", "db2.internal", "String", true); err != nil {
		t.Fatalf("PutParameter overwrite failed: %v", err)
	}
	got, err := callerA.GetParameter(ctx, "/app/db/host", false)
	if err != nil || got.Value != "db2.internal" || got.Type != "String" {
		t.Fatalf("GetParameter String mismatch: %+v err=%v", got, err)
	}

	if err := callerA.PutParameter(ctx, "/app/db/pass", "s3cr3t!", "SecureString", false); err != nil {
		t.Fatalf("PutParameter SecureString failed: %v", err)
	}
	if _, err := callerA.GetParameter(ctx, "/app/db/pass", false); !errors.Is(err, ErrUnsupportedOp) {
		t.Fatalf("expected ErrUnsupportedOp for SecureString without WithDecryption, got %v", err)
	}
	dec, err := callerA.GetParameter(ctx, "/app/db/pass", true)
	if err != nil || dec.Value != "s3cr3t!" || dec.Type != "SecureString" {
		t.Fatalf("GetParameter SecureString decrypted mismatch: %+v err=%v", dec, err)
	}

	// Cold client without warm paramTypes must inspect bridge_type label via GetSecret
	coldClient, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coldClient.GetParameter(ctx, "/app/db/pass", false); !errors.Is(err, ErrUnsupportedOp) {
		t.Fatalf("expected cold-client ErrUnsupportedOp for SecureString without WithDecryption, got %v", err)
	}

	// Fresh cold client calling GetParameter(withDecryption=true) must also return Type="SecureString"
	coldDecClient, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	coldDec, err := coldDecClient.GetParameter(ctx, "/app/db/pass", true)
	if err != nil || coldDec.Value != "s3cr3t!" || coldDec.Type != "SecureString" {
		t.Fatalf("expected cold-client GetParameter(withDecryption=true) Type=SecureString, got %+v err=%v", coldDec, err)
	}
	if cachedType, ok := coldDecClient.state.getParamType("/app/db/pass"); !ok || cachedType != "SecureString" {
		t.Fatalf("expected coldDecClient to cache paramType=SecureString, got (%q, %v)", cachedType, ok)
	}

	// Principal isolation check on another actor
	if gotB, err := callerB.GetParameter(ctx, "/app/db/host", false); err != nil || gotB.Value != "db2.internal" {
		t.Fatalf("callerB GetParameter mismatch: %+v err=%v", gotB, err)
	}

	if err := callerA.DeleteParameter(ctx, "/app/db/pass"); err != nil {
		t.Fatalf("DeleteParameter failed: %v", err)
	}
	if _, err := callerA.GetParameter(ctx, "/app/db/pass", true); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after DeleteParameter, got %v", err)
	}
	if err := callerA.DeleteParameter(ctx, "/app/db/pass"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound deleting missing parameter, got %v", err)
	}
}

func TestSSMPutParameterOverwriteTypeTransitionAndPermissionFallback(t *testing.T) {
	rec, c, sm, kc := startTestServerAndClients(t)
	ctx := context.Background()

	if err := c.PutParameter(ctx, "/app/mode", "plain-v1", "String", false); err != nil {
		t.Fatalf("PutParameter initial String failed: %v", err)
	}
	if err := c.PutParameter(ctx, "/app/mode", "now-sec", "SecureString", true); err != nil {
		t.Fatalf("PutParameter overwrite String->SecureString failed: %v", err)
	}

	// Cold client with withDecryption=false must enforce ErrUnsupportedOp via updated bridge_type label
	coldRaw, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coldRaw.GetParameter(ctx, "/app/mode", false); !errors.Is(err, ErrUnsupportedOp) {
		t.Fatalf("expected ErrUnsupportedOp on cold client after String->SecureString overwrite, got %v", err)
	}

	// Fresh cold client with withDecryption=true must return Type="SecureString" and updated value
	coldDec, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := coldDec.GetParameter(ctx, "/app/mode", true)
	if err != nil || got.Type != "SecureString" || got.Value != "now-sec" {
		t.Fatalf("cold GetParameter(withDecryption=true) mismatch after overwrite: %+v err=%v", got, err)
	}

	// Overwrite back SecureString -> String updates bridge_type label
	if err := c.PutParameter(ctx, "/app/mode", "plain-v2", "String", true); err != nil {
		t.Fatalf("PutParameter overwrite SecureString->String failed: %v", err)
	}
	coldPlain, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	gotPlain, err := coldPlain.GetParameter(ctx, "/app/mode", false)
	if err != nil || gotPlain.Type != "String" || gotPlain.Value != "plain-v2" {
		t.Fatalf("cold GetParameter after SecureString->String overwrite mismatch: %+v err=%v", gotPlain, err)
	}

	// Overwrite when UpdateSecret returns PermissionDenied must still succeed writing new version
	secretPath := "projects/test-project/secrets/ssm_--_app_--_ro-meta"
	if err := c.PutParameter(ctx, "/app/ro-meta", "v1", "String", false); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	rec.denyUpdateSecrets[secretPath] = true
	rec.mu.Unlock()
	if err := c.PutParameter(ctx, "/app/ro-meta", "v2", "SecureString", true); err != nil {
		t.Fatalf("expected PutParameter overwrite to ignore UpdateSecret PermissionDenied, got %v", err)
	}

	// Cold GetParameter when GetSecret returns PermissionDenied must fall back to Type="String"
	rec.mu.Lock()
	rec.denySecrets[secretPath] = true
	rec.mu.Unlock()
	coldDenied, err := NewClient(sm, kc, "test-project", nil)
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := coldDenied.GetParameter(ctx, "/app/ro-meta", true)
	if err != nil || fallback.Type != "String" || fallback.Value != "v2" {
		t.Fatalf("expected fallback Type=String on GetSecret PermissionDenied, got %+v err=%v", fallback, err)
	}
}

func TestKMSOperationsAndKeyVault(t *testing.T) {
	rec, c, _, _ := startTestServerAndClients(t)
	ctx := context.Background()
	caller := c.ForAuditActor(core.AuditActor{Actor: "crypto-svc@corp.com"})

	keyName := "projects/test-project/locations/global/keyRings/r/cryptoKeys/k"
	asymKeyName := "projects/test-project/locations/global/keyRings/r/cryptoKeys/sign-k/cryptoKeyVersions/1"

	// Encrypt / Decrypt + AAD integrity
	blob, err := caller.KMSEncrypt(ctx, keyName, []byte("hello-kms"), map[string]string{"env": "prod"})
	if err != nil {
		t.Fatalf("KMSEncrypt failed: %v", err)
	}
	pt, err := caller.KMSDecrypt(ctx, blob, map[string]string{"env": "prod"})
	if err != nil || string(pt) != "hello-kms" {
		t.Fatalf("KMSDecrypt mismatch: pt=%q err=%v", pt, err)
	}
	if _, err := caller.KMSDecrypt(ctx, blob, map[string]string{"env": "dev"}); !errors.Is(err, ErrBadCipher) {
		t.Fatalf("expected ErrBadCipher on AAD mismatch, got %v", err)
	}

	// GenerateDataKey AES_256 and AES_128
	dek256, ct256, err := caller.KMSGenerateDataKey(ctx, keyName, "AES_256", map[string]string{"k": "v"})
	if err != nil || len(dek256) != 32 {
		t.Fatalf("KMSGenerateDataKey AES_256 failed: len=%d err=%v", len(dek256), err)
	}
	decDEK, err := caller.KMSDecrypt(ctx, ct256, map[string]string{"k": "v"})
	if err != nil || string(decDEK) != string(dek256) {
		t.Fatalf("decrypted DEK mismatch")
	}
	dek128, _, err := caller.KMSGenerateDataKey(ctx, keyName, "AES_128", nil)
	if err != nil || len(dek128) != 16 {
		t.Fatalf("KMSGenerateDataKey AES_128 failed: len=%d err=%v", len(dek128), err)
	}

	// Key Vault Key + KMS Sign (RAW SHA-256/384/512 + DIGEST) + KVSign
	pemStr, err := caller.KVGetKey(ctx, asymKeyName)
	if err != nil || !strings.Contains(pemStr, "BEGIN PUBLIC KEY") {
		t.Fatalf("KVGetKey failed: pem=%q err=%v", pemStr, err)
	}
	blk, _ := pem.Decode([]byte(pemStr))
	pubAny, err := x509.ParsePKIXPublicKey(blk.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	pubEC := pubAny.(*ecdsa.PublicKey)

	msg := []byte("payload-to-sign")
	rawSig, err := caller.KMSSign(ctx, asymKeyName, msg, "RAW", "ECDSA_SHA_256")
	if err != nil {
		t.Fatalf("KMSSign RAW failed: %v", err)
	}
	sum256 := sha256.Sum256(msg)
	if !ecdsa.VerifyASN1(pubEC, sum256[:], rawSig) {
		t.Fatal("ECDSA signature verification failed for KMSSign RAW")
	}

	digSig, err := caller.KMSSign(ctx, asymKeyName, sum256[:], "DIGEST", "ECDSA_SHA_256")
	if err != nil || !ecdsa.VerifyASN1(pubEC, sum256[:], digSig) {
		t.Fatalf("KMSSign DIGEST verification failed: err=%v", err)
	}
	if _, err := caller.KMSSign(ctx, asymKeyName, msg, "RAW", "ECDSA_SHA_384"); err != nil {
		t.Fatalf("KMSSign SHA-384 failed: %v", err)
	}
	if _, err := caller.KMSSign(ctx, asymKeyName, msg, "RAW", "ECDSA_SHA_512"); err != nil {
		t.Fatalf("KMSSign SHA-512 failed: %v", err)
	}

	kvSig, err := caller.KVSign(ctx, asymKeyName, sum256[:])
	if err != nil || !ecdsa.VerifyASN1(pubEC, sum256[:], kvSig) {
		t.Fatalf("KVSign verification failed: err=%v", err)
	}

	rec.mu.Lock()
	algsJoined := strings.Join(rec.signAlgs, ",")
	rec.mu.Unlock()
	for _, want := range []string{"SHA256", "SHA384", "SHA512"} {
		if !strings.Contains(algsJoined, want) {
			t.Fatalf("expected %s recorded in AsymmetricSign, got %q", want, algsJoined)
		}
	}

	// Key Vault Secret + Certificate
	if err := caller.KVSetSecret(ctx, "api-token", "tok-1"); err != nil {
		t.Fatalf("KVSetSecret failed: %v", err)
	}
	if err := caller.KVSetSecret(ctx, "api-token", "tok-2"); err != nil {
		t.Fatalf("KVSetSecret update failed: %v", err)
	}
	kvVal, err := caller.KVGetSecret(ctx, "api-token")
	if err != nil || kvVal != "tok-2" {
		t.Fatalf("KVGetSecret mismatch: val=%q err=%v", kvVal, err)
	}
	if _, err := caller.KVGetSecret(ctx, "missing-kv"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing KV secret, got %v", err)
	}

	// Seed a certificate under cert/<name>
	certBytes := []byte{0x30, 0x82, 0x01, 0x0a, 0x02, 0x01, 0x01}
	if err := caller.createSecretContainer(ctx, "cert_--_tls-ingress", nil, true); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.addSecretVersion(ctx, "cert_--_tls-ingress", certBytes); err != nil {
		t.Fatal(err)
	}
	cer, x5t, err := caller.KVGetCertificate(ctx, "tls-ingress")
	if err != nil {
		t.Fatalf("KVGetCertificate failed: %v", err)
	}
	const wantX5tHex = "9eb989729294d6d686b511feeb569381f532a414"
	if string(cer) != string(certBytes) || hex.EncodeToString(x5t) != wantX5tHex {
		t.Fatalf("KVGetCertificate mismatch: cer=%x x5t=%x want=%s", cer, x5t, wantX5tHex)
	}
	if _, _, err := caller.KVGetCertificate(ctx, "missing-cert"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing cert, got %v", err)
	}
}

func TestComputeX5tThumbprintRFC3174Vectors(t *testing.T) {
	vectors := []struct {
		name    string
		input   []byte
		wantHex string
	}{
		{
			name:    "empty",
			input:   nil,
			wantHex: "da39a3ee5e6b4b0d3255bfef95601890afd80709",
		},
		{
			name:    "abc",
			input:   []byte("abc"),
			wantHex: "a9993e364706816aba3e25717850c26c9cd0d89d",
		},
		{
			name:    "448-bit RFC 3174 multi-block",
			input:   []byte("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
			wantHex: "84983e441c3bd26ebaae4aa1f95129e5e54670f1",
		},
		{
			name:    "55-byte single-block padding boundary",
			input:   bytes.Repeat([]byte{0x80}, 55),
			wantHex: "31792935405f75ca6a9af2280f3cba26fde11c85",
		},
		{
			name:    "56-byte two-block padding boundary",
			input:   bytes.Repeat([]byte{0x80}, 56),
			wantHex: "416a603b399ddd4c9482b30c7fd75e217c03664f",
		},
		{
			name:    "64-byte full-block boundary",
			input:   bytes.Repeat([]byte{0xff}, 64),
			wantHex: "ffc6261e487efa8c7442069f71acfc4aa826993d",
		},
		{
			name:    "non-zero offset subslice",
			input:   []byte{0x00, 0x61, 0x62, 0x63, 0xff}[1:4],
			wantHex: "a9993e364706816aba3e25717850c26c9cd0d89d",
		},
	}

	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			got := computeX5tThumbprint(tc.input)
			if len(got) != 20 {
				t.Fatalf("digest length = %d, want 20", len(got))
			}
			if gotHex := hex.EncodeToString(got); gotHex != tc.wantHex {
				t.Fatalf("computeX5tThumbprint = %s, want %s", gotHex, tc.wantHex)
			}
		})
	}
}

func TestAppConfigurationLifecycleETagAndReadOnly(t *testing.T) {
	_, c, _, _ := startTestServerAndClients(t)
	ctx := context.Background()
	caller := c.ForAuditActor(core.AuditActor{Actor: "appconfig@corp.com"})

	badETag := "does-not-exist"
	if _, err := caller.SetConfigurationSetting(ctx, ConfigurationSetting{Key: "feature/x", Value: "on"}, &badETag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when setting non-existent key with ifMatchETag, got %v", err)
	}

	s1, err := caller.SetConfigurationSetting(ctx, ConfigurationSetting{
		Key:   "feature/x",
		Value: "off",
		Label: "prod/us",
		Tags:  map[string]string{"team": "core"},
	}, nil)
	if err != nil || s1.ETag == "" || s1.ContentType != "text/plain" || s1.ReadOnly {
		t.Fatalf("SetConfigurationSetting initial failed: %+v err=%v", s1, err)
	}

	// ETag 304 Not Modified returns (nil, nil)
	notMod, err := caller.GetConfigurationSetting(ctx, "feature/x", "prod/us", &s1.ETag)
	if err != nil || notMod != nil {
		t.Fatalf("expected (nil, nil) for matching If-None-Match ETag, got %+v err=%v", notMod, err)
	}
	otherETag := "stale-etag"
	fetched, err := caller.GetConfigurationSetting(ctx, "feature/x", "prod/us", &otherETag)
	if err != nil || fetched == nil || fetched.Value != "off" || fetched.Tags["team"] != "core" {
		t.Fatalf("GetConfigurationSetting failed: %+v err=%v", fetched, err)
	}
	if _, err := caller.GetConfigurationSetting(ctx, "missing", "", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing setting, got %v", err)
	}

	// Conditional update
	if _, err := caller.SetConfigurationSetting(ctx, ConfigurationSetting{Key: "feature/x", Value: "on", Label: "prod/us"}, &otherETag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on stale ETag, got %v", err)
	}
	s2, err := caller.SetConfigurationSetting(ctx, ConfigurationSetting{Key: "feature/x", Value: "on", Label: "prod/us"}, &s1.ETag)
	if err != nil || s2.Value != "on" || s2.ETag == s1.ETag {
		t.Fatalf("conditional SetConfigurationSetting failed: %+v err=%v", s2, err)
	}

	// ReadOnly lock blocks writes & deletes with ErrConflict
	locked, err := caller.SetReadOnly(ctx, "feature/x", "prod/us", true)
	if err != nil || !locked.ReadOnly {
		t.Fatalf("SetReadOnly(true) failed: %+v err=%v", locked, err)
	}
	if _, err := caller.SetConfigurationSetting(ctx, ConfigurationSetting{Key: "feature/x", Value: "blocked", Label: "prod/us"}, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict updating locked setting, got %v", err)
	}
	if err := caller.DeleteConfigurationSetting(ctx, "feature/x", "prod/us"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict deleting locked setting, got %v", err)
	}

	unlocked, err := caller.SetReadOnly(ctx, "feature/x", "prod/us", false)
	if err != nil || unlocked.ReadOnly {
		t.Fatalf("SetReadOnly(false) failed: %+v err=%v", unlocked, err)
	}
	if err := caller.DeleteConfigurationSetting(ctx, "feature/x", "prod/us"); err != nil {
		t.Fatalf("DeleteConfigurationSetting failed: %v", err)
	}
	if err := caller.DeleteConfigurationSetting(ctx, "feature/x", "prod/us"); err != nil {
		t.Fatalf("idempotent DeleteConfigurationSetting failed: %v", err)
	}
}

func TestAuditHeadersAcrossAllRPCsAndMapError(t *testing.T) {
	rec, c, _, _ := startTestServerAndClients(t)
	ctx := context.Background()
	actor := "audit-actor@corp.com"
	caller := c.ForAuditActor(core.AuditActor{Actor: actor})

	keyName := "projects/test-project/locations/global/keyRings/r/cryptoKeys/k"
	if _, err := caller.CreateSecret(ctx, "audit-sec", "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.PutSecretValue(ctx, "audit-sec", "v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.GetSecretValueWithOptions(ctx, "audit-sec", "", "AWSPREVIOUS"); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.DeleteSecret(ctx, "audit-sec", false, nil); err != nil {
		t.Fatal(err)
	}
	if err := caller.RestoreSecret(ctx, "audit-sec"); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.DeleteSecret(ctx, "audit-sec", true, nil); err != nil {
		t.Fatal(err)
	}
	if err := caller.PutParameter(ctx, "/audit/p", "v", "String", false); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.GetParameter(ctx, "/audit/p", false); err != nil {
		t.Fatal(err)
	}
	_, ct, err := caller.KMSGenerateDataKey(ctx, keyName, "AES_256", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := caller.KMSDecrypt(ctx, ct, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.KMSSign(ctx, keyName, []byte("m"), "RAW", "ECDSA_SHA_256"); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.KVGetKey(ctx, keyName); err != nil {
		t.Fatal(err)
	}

	rec.mu.Lock()
	for _, op := range []string{
		"CreateSecret", "AddSecretVersion", "ListSecretVersions",
		"AccessSecretVersion", "UpdateSecret", "DeleteSecret",
		"Encrypt", "Decrypt", "AsymmetricSign", "GetPublicKey",
	} {
		vals := rec.reasons[op]
		if len(vals) == 0 || !strings.Contains(vals[0], actor) {
			rec.mu.Unlock()
			t.Fatalf("expected x-goog-request-reason on %s containing %q, got %v", op, actor, vals)
		}
	}
	rec.mu.Unlock()

	if MapError(nil) != nil {
		t.Fatal("expected MapError(nil) == nil")
	}
	cases := []struct {
		code codes.Code
		want error
	}{
		{codes.NotFound, ErrNotFound},
		{codes.PermissionDenied, ErrDenied},
		{codes.InvalidArgument, ErrBadCipher},
		{codes.AlreadyExists, ErrExists},
		{codes.FailedPrecondition, ErrInvalidRequest},
		{codes.Unavailable, ErrBusy},
		{codes.ResourceExhausted, ErrBusy},
	}
	for _, tc := range cases {
		if got := MapError(status.Error(tc.code, "boom")); !errors.Is(got, tc.want) {
			t.Fatalf("MapError(%v) = %v, want %v", tc.code, got, tc.want)
		}
	}
}
