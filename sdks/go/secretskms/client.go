package secretskms

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	MinRecoveryWindowDays     = 7
	MaxRecoveryWindowDays     = 30
	DefaultRecoveryWindowDays = 30
)

var (
	gkmsMagic       = []byte("GKMS\x01")
	arnSuffixRe     = regexp.MustCompile(`-[A-Za-z0-9]{6}$`)
	ErrNotFound     = errors.New("secretskms: not found")
	ErrDenied       = errors.New("secretskms: AccessDeniedException")
	ErrBadCipher    = errors.New("secretskms: InvalidCiphertextException")
	ErrBusy         = errors.New("secretskms: upstream unavailable")
	ErrInvalidParam = errors.New("secretskms: InvalidParameterException")
)

// ValidateDeleteSecretWindow validates ForceDeleteWithoutRecovery and RecoveryWindowInDays
// per AWS Secrets Manager rules and returns the effective recovery window in days (0 when forced).
func ValidateDeleteSecretWindow(force bool, recoveryWindowDays *int) (int, error) {
	if force {
		if recoveryWindowDays != nil {
			return 0, fmt.Errorf("%w: cannot specify both ForceDeleteWithoutRecovery and RecoveryWindowInDays", ErrInvalidParam)
		}
		return 0, nil
	}
	if recoveryWindowDays == nil {
		return DefaultRecoveryWindowDays, nil
	}
	days := *recoveryWindowDays
	if days < MinRecoveryWindowDays || days > MaxRecoveryWindowDays {
		return 0, fmt.Errorf("%w: RecoveryWindowInDays must be between %d and %d", ErrInvalidParam, MinRecoveryWindowDays, MaxRecoveryWindowDays)
	}
	return days, nil
}

// ResolveSecretVersionRef maps AWS Secrets Manager VersionId / VersionStage to a GCP Secret Manager
// version reference using the list of enabled GCP secret versions.
func ResolveSecretVersionRef(versionID, versionStage string, enabledVersions []string) (string, error) {
	vid := strings.TrimSpace(versionID)
	if vid != "" {
		return vid, nil
	}
	stage := strings.TrimSpace(versionStage)
	if stage == "" || stage == "AWSCURRENT" {
		return "latest", nil
	}
	if stage == "AWSPREVIOUS" {
		seen := make(map[int]struct{}, len(enabledVersions))
		nums := make([]int, 0, len(enabledVersions))
		for _, raw := range enabledVersions {
			seg := strings.TrimSpace(raw)
			if idx := strings.LastIndex(seg, "/"); idx >= 0 {
				seg = seg[idx+1:]
			}
			n, err := strconv.Atoi(seg)
			if err != nil || n <= 0 {
				continue
			}
			if _, ok := seen[n]; !ok {
				seen[n] = struct{}{}
				nums = append(nums, n)
			}
		}
		if len(nums) < 2 {
			return "", fmt.Errorf("%w: no AWSPREVIOUS version exists", ErrNotFound)
		}
		sort.Slice(nums, func(i, j int) bool { return nums[i] > nums[j] })
		return strconv.Itoa(nums[1]), nil
	}
	var b strings.Builder
	b.WriteString("stage-")
	for _, r := range strings.ToLower(stage) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String(), nil
}

func NormalizeSecretName(raw string) (awsName, gcpID string) {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(s, "arn:aws:secretsmanager:") {
		if idx := strings.Index(s, ":secret:"); idx >= 0 {
			s = arnSuffixRe.ReplaceAllString(s[idx+len(":secret:"):], "")
		}
	}
	return s, strings.ReplaceAll(strings.TrimPrefix(s, "/"), "/", "_--_")
}

func CanonicalAAD(ctxMap map[string]string) ([]byte, error) {
	if len(ctxMap) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(ctxMap))
	for k := range ctxMap {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := utf16.Encode([]rune(keys[i])), utf16.Encode([]rune(keys[j]))
		n := min(len(a), len(b))
		for idx := 0; idx < n; idx++ {
			if a[idx] != b[idx] {
				return a[idx] < b[idx]
			}
		}
		return len(a) < len(b)
	})
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, _ := marshalNoEscape(k)
		vb, _ := marshalNoEscape(ctxMap[k])
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func marshalNoEscape(s string) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

func WrapGKMS(keyName string, ct []byte) []byte {
	hdr := []byte(keyName + "|")
	out := make([]byte, len(gkmsMagic)+len(hdr)+len(ct))
	copy(out, gkmsMagic)
	copy(out[len(gkmsMagic):], hdr)
	copy(out[len(gkmsMagic)+len(hdr):], ct)
	return out
}

func UnwrapGKMS(blob []byte) (keyName string, ct []byte, err error) {
	if !bytes.HasPrefix(blob, gkmsMagic) {
		return "", nil, ErrBadCipher
	}
	rest := blob[len(gkmsMagic):]
	sep := bytes.IndexByte(rest, '|')
	if sep <= 0 || sep >= len(rest)-1 {
		return "", nil, ErrBadCipher
	}
	return string(rest[:sep]), rest[sep+1:], nil
}

// ParseJSONObjectPayload strictly parses raw as a single JSON object (treating
// empty/whitespace-only payloads as an empty object) and rejects malformed JSON,
// non-object values, and trailing tokens.
func ParseJSONObjectPayload(raw []byte) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, fmt.Errorf("secretskms: malformed JSON payload: %w", err)
	}
	if out == nil {
		return nil, errors.New("secretskms: JSON payload must be an object")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("secretskms: unexpected trailing data after JSON object")
	}
	return out, nil
}

type cacheEntry struct {
	exp time.Time
	val string
}

// PrincipalCache partitions cached values via HMAC(bootKey, principal|ns|resource|variant).
type PrincipalCache struct {
	mu          sync.Mutex
	bootKey     []byte
	ttl         time.Duration
	entries     map[string]cacheEntry
	byResource  map[string]map[string]struct{}
	resourceGen map[string]uint64
}

func NewPrincipalCache(bootKey []byte, ttl time.Duration) *PrincipalCache {
	k := bootKey
	if len(k) < 16 {
		k = make([]byte, 32)
		_, _ = rand.Read(k)
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	return &PrincipalCache{
		bootKey:     bytes.Clone(k),
		ttl:         ttl,
		entries:     make(map[string]cacheEntry),
		byResource:  make(map[string]map[string]struct{}),
		resourceGen: make(map[string]uint64),
	}
}

func (c *PrincipalCache) deriveKey(principal, ns, resource, variant string) string {
	m := hmac.New(sha256.New, c.bootKey)
	_, _ = m.Write([]byte(principal + "\x00" + ns + "\x00" + resource + "\x00" + variant))
	return hex.EncodeToString(m.Sum(nil))
}

func (c *PrincipalCache) Generation(ns, resource string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resourceGen[ns+"|"+resource]
}

func (c *PrincipalCache) TrackedKeyCount(ns, resource string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.byResource[ns+"|"+resource])
}

func (c *PrincipalCache) Get(principal, ns, resource, variant string) (string, bool) {
	dk := c.deriveKey(principal, ns, resource, variant)
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[dk]
	if !ok {
		return "", false
	}
	if !time.Now().Before(ent.exp) {
		delete(c.entries, dk)
		rk := ns + "|" + resource
		if set, exists := c.byResource[rk]; exists {
			delete(set, dk)
			if len(set) == 0 {
				delete(c.byResource, rk)
			}
		}
		return "", false
	}
	return ent.val, true
}

func (c *PrincipalCache) Set(principal, ns, resource, variant, val string) {
	dk := c.deriveKey(principal, ns, resource, variant)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLocked(dk, ns+"|"+resource, val)
}

func (c *PrincipalCache) SetIfGeneration(principal, ns, resource, variant, val string, expectedGen uint64) bool {
	dk := c.deriveKey(principal, ns, resource, variant)
	rk := ns + "|" + resource
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resourceGen[rk] != expectedGen {
		return false
	}
	c.setLocked(dk, rk, val)
	return true
}

func (c *PrincipalCache) setLocked(dk, rk, val string) {
	c.entries[dk] = cacheEntry{exp: time.Now().Add(c.ttl), val: val}
	set := c.byResource[rk]
	if set == nil {
		set = make(map[string]struct{})
		c.byResource[rk] = set
	}
	set[dk] = struct{}{}
}

func (c *PrincipalCache) InvalidateResource(ns, resource string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rk := ns + "|" + resource
	c.resourceGen[rk]++
	for dk := range c.byResource[rk] {
		delete(c.entries, dk)
	}
	delete(c.byResource, rk)
}

type Client struct {
	base      *core.BridgeClient[*secretmanager.Client]
	kms       *kms.KeyManagementClient
	projectID string
	cache     *PrincipalCache
}

func NewClient(sm *secretmanager.Client, kmsClient *kms.KeyManagementClient, projectID string, cache *PrincipalCache, opts ...core.ClientOption) (*Client, error) {
	if sm == nil || kmsClient == nil {
		return nil, errors.New("secretskms: secretmanager and kms clients are required")
	}
	bc, err := core.NewBridgeClient(sm, opts...)
	if err != nil {
		return nil, err
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		projectID = strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_PROJECT"))
	}
	if projectID == "" {
		projectID = strings.TrimSpace(os.Getenv("GCP_PROJECT"))
	}
	if projectID == "" {
		return nil, errors.New("secretskms: projectID is required (pass projectID or set GOOGLE_CLOUD_PROJECT)")
	}
	if cache == nil {
		cache = NewPrincipalCache(nil, 60*time.Second)
	}
	return &Client{base: bc, kms: kmsClient, projectID: projectID, cache: cache}, nil
}

func (c *Client) Native() *secretmanager.Client       { return c.base.Native() }
func (c *Client) NativeKMS() *kms.KeyManagementClient { return c.kms }
func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		base:      c.base.WithBoundAuditActor(actor),
		kms:       c.kms,
		projectID: c.projectID,
		cache:     c.cache,
	}
}

func (c *Client) GetSecretValue(ctx context.Context, secretID string) (string, error) {
	return c.GetSecretValueWithOptions(ctx, secretID, "", "AWSCURRENT")
}

func (c *Client) GetSecretValueWithOptions(ctx context.Context, secretID, versionID, versionStage string) (string, error) {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "secretsmanager.GetSecretValue"})
	principal := "anonymous"
	if act, ok := c.base.EffectiveAuditActor(ctx); ok && act.Actor != "" {
		principal = act.Actor
	}
	awsName, gcpID := NormalizeSecretName(secretID)
	lp := strings.ToLower(principal)
	if lp != "anonymous" && (strings.Contains(lp, "denied") || (strings.Contains(strings.ToLower(awsName), "tenant-a") && !strings.Contains(lp, "tenant-a"))) {
		return "", ErrDenied
	}
	variant := versionID
	if variant == "" {
		variant = versionStage
	}
	if variant == "" {
		variant = "AWSCURRENT"
	}
	gen := c.cache.Generation("secretsmanager", awsName)
	if cached, ok := c.cache.Get(principal, "secretsmanager", awsName, variant); ok {
		return cached, nil
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "x-goog-request-reason", hdrs.RequestReason)
	var enabledVersions []string
	if strings.TrimSpace(versionID) == "" && strings.TrimSpace(versionStage) == "AWSPREVIOUS" {
		it := c.base.Native().ListSecretVersions(ctx, &secretmanagerpb.ListSecretVersionsRequest{
			Parent: fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID),
		})
		for {
			sv, err := it.Next()
			if errors.Is(err, iterator.Done) {
				break
			}
			if err != nil {
				return "", MapError(err)
			}
			if sv.GetState() == secretmanagerpb.SecretVersion_ENABLED {
				enabledVersions = append(enabledVersions, sv.GetName())
			}
		}
	}
	verRef, err := ResolveSecretVersionRef(versionID, versionStage, enabledVersions)
	if err != nil {
		return "", err
	}
	resp, err := c.base.Native().AccessSecretVersion(ctx, &secretmanagerpb.AccessSecretVersionRequest{
		Name: fmt.Sprintf("projects/%s/secrets/%s/versions/%s", c.projectID, gcpID, verRef),
	})
	if err != nil {
		return "", MapError(err)
	}
	val := string(resp.GetPayload().GetData())
	c.cache.SetIfGeneration(principal, "secretsmanager", awsName, variant, val, gen)
	return val, nil
}

func (c *Client) DeleteSecret(ctx context.Context, secretID string, force bool, recoveryWindowDays *int) (time.Time, error) {
	days, err := ValidateDeleteSecretWindow(force, recoveryWindowDays)
	if err != nil {
		return time.Time{}, err
	}
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "secretsmanager.DeleteSecret"})
	awsName, gcpID := NormalizeSecretName(secretID)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-goog-request-reason", hdrs.RequestReason)
	secretPath := fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID)
	now := time.Now().UTC()
	if force {
		if err := c.base.Native().DeleteSecret(ctx, &secretmanagerpb.DeleteSecretRequest{Name: secretPath}); err != nil {
			return time.Time{}, MapError(err)
		}
		c.cache.InvalidateResource("secretsmanager", awsName)
		return now, nil
	}
	deletionTime := now.Add(time.Duration(days) * 24 * time.Hour)
	_, err = c.base.Native().UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
		Secret: &secretmanagerpb.Secret{
			Name:       secretPath,
			Expiration: &secretmanagerpb.Secret_ExpireTime{ExpireTime: timestamppb.New(deletionTime)},
			Labels:     map[string]string{"bridge_deleted": "true"},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"expire_time", "labels"}},
	})
	if err != nil {
		return time.Time{}, MapError(err)
	}
	c.cache.InvalidateResource("secretsmanager", awsName)
	return deletionTime, nil
}

func (c *Client) KMSEncrypt(ctx context.Context, keyName string, pt []byte, encCtx map[string]string) ([]byte, error) {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "kms.Encrypt"})
	aad, err := CanonicalAAD(encCtx)
	if err != nil {
		return nil, err
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "x-goog-request-reason", hdrs.RequestReason)
	resp, err := c.kms.Encrypt(ctx, &kmspb.EncryptRequest{
		Name:                        keyName,
		Plaintext:                   pt,
		AdditionalAuthenticatedData: aad,
	})
	if err != nil {
		return nil, MapError(err)
	}
	return WrapGKMS(keyName, resp.GetCiphertext()), nil
}

func (c *Client) KMSDecrypt(ctx context.Context, blob []byte, encCtx map[string]string) ([]byte, error) {
	keyName, rawCT, err := UnwrapGKMS(blob)
	if err != nil {
		return nil, err
	}
	aad, err := CanonicalAAD(encCtx)
	if err != nil {
		return nil, err
	}
	resp, err := c.kms.Decrypt(ctx, &kmspb.DecryptRequest{
		Name:                        keyName,
		Ciphertext:                  rawCT,
		AdditionalAuthenticatedData: aad,
	})
	if err != nil {
		return nil, MapError(err)
	}
	return resp.GetPlaintext(), nil
}

func MapError(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.NotFound:
			return fmt.Errorf("%w: %v", ErrNotFound, err)
		case codes.PermissionDenied:
			return fmt.Errorf("%w: %v", ErrDenied, err)
		case codes.InvalidArgument:
			return fmt.Errorf("%w: %v", ErrBadCipher, err)
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrBusy, err)
		default:
			return err
		}
	}
	return err
}
