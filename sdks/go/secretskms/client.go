package secretskms

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/bits"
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
	gkmsMagic             = []byte("GKMS\x01")
	arnSuffixRe           = regexp.MustCompile(`-[A-Za-z0-9]{6}$`)
	ErrNotFound           = errors.New("secretskms: not found")
	ErrDenied             = errors.New("secretskms: AccessDeniedException")
	ErrBadCipher          = errors.New("secretskms: InvalidCiphertextException")
	ErrBusy               = errors.New("secretskms: upstream unavailable")
	ErrInvalidParam       = errors.New("secretskms: InvalidParameterException")
	ErrExists             = errors.New("secretskms: ResourceExistsException")
	ErrConflict           = errors.New("secretskms: Conflict")
	ErrPreconditionFailed = errors.New("secretskms: PreconditionFailed")
	ErrInvalidRequest     = errors.New("secretskms: InvalidRequestException")
	ErrUnsupportedOp      = errors.New("secretskms: UnsupportedOperationException")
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

// AppConfigSecretID deterministically encodes an App Configuration key and optional
// label into a GCP Secret Manager secret ID (<= 255 characters).
func AppConfigSecretID(key, label string) string {
	lblPart := "__nolbl__"
	if label != "" {
		lblPart = "__lbl__" + encodeAppConfigPart(label)
	}
	sid := "appconfig_--_" + encodeAppConfigPart(key) + lblPart
	if len(sid) <= 255 {
		return sid
	}
	sum := sha256.Sum256([]byte(key + "\x00" + label))
	return sid[:230] + "__" + hex.EncodeToString(sum[:])[:16]
}

func encodeAppConfigPart(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if (r >= '0' && r <= '9') || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			fmt.Fprintf(&b, "_%02x_", r)
		}
	}
	return b.String()
}

func sanitizeAppConfigLabel(label string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(label) {
		if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
		if b.Len() >= 63 {
			break
		}
	}
	return b.String()
}

// SSMParameter represents an AWS Systems Manager Parameter Store entry.
type SSMParameter struct {
	Name    string
	Type    string
	Value   string
	Version int64
}

// ConfigurationSetting represents an Azure App Configuration key-value setting.
type ConfigurationSetting struct {
	Key         string            `json:"key"`
	Value       string            `json:"value"`
	Label       string            `json:"label,omitempty"`
	ContentType string            `json:"content_type,omitempty"`
	ETag        string            `json:"etag,omitempty"`
	ReadOnly    bool              `json:"read_only"`
	Tags        map[string]string `json:"tags,omitempty"`
}

type clientState struct {
	mu                 sync.Mutex
	paramTypes         map[string]string
	scheduledDeletions map[string]time.Time
}

func newClientState() *clientState {
	return &clientState{
		paramTypes:         make(map[string]string),
		scheduledDeletions: make(map[string]time.Time),
	}
}

func (s *clientState) isScheduledForDeletion(awsName string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.scheduledDeletions[awsName]
	return ok
}

func (s *clientState) markScheduledDeletion(awsName string, deletionTime time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scheduledDeletions[awsName] = deletionTime
}

func (s *clientState) clearScheduledDeletion(awsName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.scheduledDeletions, awsName)
}

func (s *clientState) setParamType(name, paramType string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paramTypes[name] = paramType
}

func (s *clientState) getParamType(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.paramTypes[name]
	return v, ok
}

func (s *clientState) deleteParamType(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.paramTypes, name)
}

type Client struct {
	base      *core.BridgeClient[*secretmanager.Client]
	kms       *kms.KeyManagementClient
	projectID string
	cache     *PrincipalCache
	state     *clientState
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
	return &Client{
		base:      bc,
		kms:       kmsClient,
		projectID: projectID,
		cache:     cache,
		state:     newClientState(),
	}, nil
}

func (c *Client) Native() *secretmanager.Client       { return c.base.Native() }
func (c *Client) NativeKMS() *kms.KeyManagementClient { return c.kms }
func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		base:      c.base.WithBoundAuditActor(actor),
		kms:       c.kms,
		projectID: c.projectID,
		cache:     c.cache,
		state:     c.state,
	}
}

func (c *Client) principal(ctx context.Context) string {
	if act, ok := c.base.EffectiveAuditActor(ctx); ok && act.Actor != "" {
		return act.Actor
	}
	return "anonymous"
}

func (c *Client) withAuditContext(ctx context.Context, srcOp string) context.Context {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	return metadata.AppendToOutgoingContext(ctx, "x-goog-request-reason", hdrs.RequestReason)
}

func (c *Client) createSecretContainer(ctx context.Context, gcpID string, labels map[string]string, ignoreAlreadyExists bool) error {
	_, err := c.base.Native().CreateSecret(ctx, &secretmanagerpb.CreateSecretRequest{
		Parent:   fmt.Sprintf("projects/%s", c.projectID),
		SecretId: gcpID,
		Secret: &secretmanagerpb.Secret{
			Replication: &secretmanagerpb.Replication{
				Replication: &secretmanagerpb.Replication_Automatic_{
					Automatic: &secretmanagerpb.Replication_Automatic{},
				},
			},
			Labels: labels,
		},
	})
	if ignoreAlreadyExists && isGRPCCode(err, codes.AlreadyExists) {
		return nil
	}
	return MapError(err)
}

func (c *Client) addSecretVersion(ctx context.Context, gcpID string, data []byte) (string, error) {
	resp, err := c.base.Native().AddSecretVersion(ctx, &secretmanagerpb.AddSecretVersionRequest{
		Parent:  fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID),
		Payload: &secretmanagerpb.SecretPayload{Data: data},
	})
	if err != nil {
		return "", MapError(err)
	}
	return extractVersionID(resp.GetName()), nil
}

func (c *Client) accessLatestSecretVersion(ctx context.Context, gcpID string) ([]byte, error) {
	resp, err := c.base.Native().AccessSecretVersion(ctx, &secretmanagerpb.AccessSecretVersionRequest{
		Name: fmt.Sprintf("projects/%s/secrets/%s/versions/latest", c.projectID, gcpID),
	})
	if err != nil {
		return nil, MapError(err)
	}
	return bytes.Clone(resp.GetPayload().GetData()), nil
}

func extractVersionID(name string) string {
	const marker = "/versions/"
	if idx := strings.LastIndex(name, marker); idx >= 0 {
		if ver := name[idx+len(marker):]; ver != "" {
			return ver
		}
	}
	return randomHex(16)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func isGRPCCode(err error, code codes.Code) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == code
}

func (c *Client) CreateSecret(ctx context.Context, secretID, secretString string) (string, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	ctx = c.withAuditContext(ctx, "secretsmanager.CreateSecret")
	if err := c.createSecretContainer(ctx, gcpID, nil, false); err != nil {
		return "", err
	}
	verID, err := c.addSecretVersion(ctx, gcpID, []byte(secretString))
	if err != nil {
		return "", err
	}
	c.state.clearScheduledDeletion(awsName)
	c.cache.InvalidateResource("secretsmanager", awsName)
	return verID, nil
}

func (c *Client) PutSecretValue(ctx context.Context, secretID, secretString string) (string, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if c.state.isScheduledForDeletion(awsName) {
		return "", fmt.Errorf("%w: secret %q is scheduled for deletion", ErrInvalidRequest, awsName)
	}
	ctx = c.withAuditContext(ctx, "secretsmanager.PutSecretValue")
	verID, err := c.addSecretVersion(ctx, gcpID, []byte(secretString))
	if err != nil {
		return "", err
	}
	c.cache.InvalidateResource("secretsmanager", awsName)
	return verID, nil
}

func (c *Client) GetSecretValue(ctx context.Context, secretID string) (string, error) {
	return c.GetSecretValueWithOptions(ctx, secretID, "", "AWSCURRENT")
}

func (c *Client) GetSecretValueWithOptions(ctx context.Context, secretID, versionID, versionStage string) (string, error) {
	principal := c.principal(ctx)
	awsName, gcpID := NormalizeSecretName(secretID)
	if c.state.isScheduledForDeletion(awsName) {
		return "", fmt.Errorf("%w: secret %q is scheduled for deletion", ErrInvalidRequest, awsName)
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
	ctx = c.withAuditContext(ctx, "secretsmanager.GetSecretValue")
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
	awsName, gcpID := NormalizeSecretName(secretID)
	ctx = c.withAuditContext(ctx, "secretsmanager.DeleteSecret")
	secretPath := fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID)
	now := time.Now().UTC()
	if force {
		if err := c.base.Native().DeleteSecret(ctx, &secretmanagerpb.DeleteSecretRequest{Name: secretPath}); err != nil {
			return time.Time{}, MapError(err)
		}
		c.state.clearScheduledDeletion(awsName)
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
	c.state.markScheduledDeletion(awsName, deletionTime)
	c.cache.InvalidateResource("secretsmanager", awsName)
	return deletionTime, nil
}

func (c *Client) RestoreSecret(ctx context.Context, secretID string) error {
	awsName, gcpID := NormalizeSecretName(secretID)
	ctx = c.withAuditContext(ctx, "secretsmanager.RestoreSecret")
	secretPath := fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID)
	_, err := c.base.Native().UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
		Secret: &secretmanagerpb.Secret{
			Name:   secretPath,
			Labels: map[string]string{},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"expire_time", "labels"}},
	})
	if err != nil {
		return MapError(err)
	}
	c.state.clearScheduledDeletion(awsName)
	c.cache.InvalidateResource("secretsmanager", awsName)
	return nil
}

func ssmBridgeTypeLabel(paramType string) string {
	switch paramType {
	case "SecureString":
		return "secure_string"
	case "StringList":
		return "string_list"
	default:
		return "string"
	}
}

func parseSSMBridgeTypeLabel(label string) string {
	switch label {
	case "secure_string":
		return "SecureString"
	case "string_list":
		return "StringList"
	case "string":
		return "String"
	default:
		return ""
	}
}

func (c *Client) PutParameter(ctx context.Context, name, value, paramType string, overwrite bool) error {
	if strings.TrimSpace(paramType) == "" {
		paramType = "String"
	}
	_, gcpID := NormalizeSecretName("ssm/" + strings.TrimLeft(name, "/"))
	ctx = c.withAuditContext(ctx, "ssm.PutParameter")
	labels := map[string]string{"bridge_type": ssmBridgeTypeLabel(paramType)}
	if err := c.createSecretContainer(ctx, gcpID, labels, false); err != nil {
		if !overwrite || !errors.Is(err, ErrExists) {
			return err
		}
		_, updateErr := c.base.Native().UpdateSecret(ctx, &secretmanagerpb.UpdateSecretRequest{
			Secret: &secretmanagerpb.Secret{
				Name:   fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID),
				Labels: labels,
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
		})
		if updateErr != nil && !isGRPCCode(updateErr, codes.PermissionDenied) {
			return MapError(updateErr)
		}
	}
	if _, err := c.addSecretVersion(ctx, gcpID, []byte(value)); err != nil {
		return err
	}
	c.state.setParamType(name, paramType)
	c.cache.InvalidateResource("ssm", name)
	return nil
}

func (c *Client) GetParameter(ctx context.Context, name string, withDecryption bool) (SSMParameter, error) {
	principal := c.principal(ctx)
	variant := "raw"
	if withDecryption {
		variant = "dec"
	}
	gen := c.cache.Generation("ssm", name)
	if cached, ok := c.cache.Get(principal, "ssm", name, variant); ok {
		var p SSMParameter
		if err := json.Unmarshal([]byte(cached), &p); err == nil {
			return p, nil
		}
	}

	ctx = c.withAuditContext(ctx, "ssm.GetParameter")
	_, gcpID := NormalizeSecretName("ssm/" + strings.TrimLeft(name, "/"))
	paramType, known := c.state.getParamType(name)
	if !known {
		sec, err := c.base.Native().GetSecret(ctx, &secretmanagerpb.GetSecretRequest{
			Name: fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID),
		})
		if err == nil {
			if bt := parseSSMBridgeTypeLabel(sec.GetLabels()["bridge_type"]); bt != "" {
				paramType = bt
				known = true
				c.state.setParamType(name, paramType)
			}
		} else if !isGRPCCode(err, codes.PermissionDenied) {
			return SSMParameter{}, MapError(err)
		}
	}
	if !known || paramType == "" {
		paramType = "String"
	}
	if paramType == "SecureString" && !withDecryption {
		return SSMParameter{}, fmt.Errorf("%w: GCP Secret Manager does not expose raw ciphertext for SecureString parameters; call GetParameter with withDecryption=true", ErrUnsupportedOp)
	}
	data, err := c.accessLatestSecretVersion(ctx, gcpID)
	if err != nil {
		return SSMParameter{}, err
	}
	param := SSMParameter{
		Name:    name,
		Type:    paramType,
		Value:   string(data),
		Version: 1,
	}
	if encoded, err := json.Marshal(param); err == nil {
		c.cache.SetIfGeneration(principal, "ssm", name, variant, string(encoded), gen)
	}
	return param, nil
}

func (c *Client) DeleteParameter(ctx context.Context, name string) error {
	ctx = c.withAuditContext(ctx, "ssm.DeleteParameter")
	_, gcpID := NormalizeSecretName("ssm/" + strings.TrimLeft(name, "/"))
	err := c.base.Native().DeleteSecret(ctx, &secretmanagerpb.DeleteSecretRequest{
		Name: fmt.Sprintf("projects/%s/secrets/%s", c.projectID, gcpID),
	})
	if err != nil {
		return MapError(err)
	}
	c.state.deleteParamType(name)
	c.cache.InvalidateResource("ssm", name)
	return nil
}

func (c *Client) kmsEncryptWithOp(ctx context.Context, srcOp, keyName string, pt []byte, encCtx map[string]string) ([]byte, error) {
	aad, err := CanonicalAAD(encCtx)
	if err != nil {
		return nil, err
	}
	ctx = c.withAuditContext(ctx, srcOp)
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

func (c *Client) KMSEncrypt(ctx context.Context, keyName string, pt []byte, encCtx map[string]string) ([]byte, error) {
	return c.kmsEncryptWithOp(ctx, "kms.Encrypt", keyName, pt, encCtx)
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
	ctx = c.withAuditContext(ctx, "kms.Decrypt")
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

func (c *Client) KMSGenerateDataKey(ctx context.Context, keyName, keySpec string, encCtx map[string]string) (plaintext, ciphertextBlob []byte, err error) {
	size := 32
	if strings.EqualFold(strings.TrimSpace(keySpec), "AES_128") {
		size = 16
	}
	plaintext = make([]byte, size)
	if _, err := rand.Read(plaintext); err != nil {
		return nil, nil, err
	}
	ciphertextBlob, err = c.kmsEncryptWithOp(ctx, "kms.GenerateDataKey", keyName, plaintext, encCtx)
	if err != nil {
		return nil, nil, err
	}
	return plaintext, ciphertextBlob, nil
}

func (c *Client) KMSSign(ctx context.Context, keyName string, message []byte, messageType, signingAlgorithm string) ([]byte, error) {
	ctx = c.withAuditContext(ctx, "kms.Sign")
	alg := strings.ToUpper(strings.TrimSpace(signingAlgorithm))
	mt := strings.ToUpper(strings.TrimSpace(messageType))
	var digest *kmspb.Digest
	switch {
	case strings.Contains(alg, "512"):
		var d []byte
		if mt == "DIGEST" {
			d = bytes.Clone(message)
		} else {
			sum := sha512.Sum512(message)
			d = sum[:]
		}
		digest = &kmspb.Digest{Digest: &kmspb.Digest_Sha512{Sha512: d}}
	case strings.Contains(alg, "384"):
		var d []byte
		if mt == "DIGEST" {
			d = bytes.Clone(message)
		} else {
			sum := sha512.Sum384(message)
			d = sum[:]
		}
		digest = &kmspb.Digest{Digest: &kmspb.Digest_Sha384{Sha384: d}}
	default:
		var d []byte
		if mt == "DIGEST" {
			d = bytes.Clone(message)
		} else {
			sum := sha256.Sum256(message)
			d = sum[:]
		}
		digest = &kmspb.Digest{Digest: &kmspb.Digest_Sha256{Sha256: d}}
	}
	resp, err := c.kms.AsymmetricSign(ctx, &kmspb.AsymmetricSignRequest{
		Name:   keyName,
		Digest: digest,
	})
	if err != nil {
		return nil, MapError(err)
	}
	return bytes.Clone(resp.GetSignature()), nil
}

func (c *Client) KVSetSecret(ctx context.Context, name, value string) error {
	ctx = c.withAuditContext(ctx, "keyvault.SetSecret")
	_, gcpID := NormalizeSecretName("kv/" + name)
	if err := c.createSecretContainer(ctx, gcpID, nil, true); err != nil {
		return err
	}
	_, err := c.addSecretVersion(ctx, gcpID, []byte(value))
	return err
}

func (c *Client) KVGetSecret(ctx context.Context, name string) (string, error) {
	ctx = c.withAuditContext(ctx, "keyvault.GetSecret")
	_, gcpID := NormalizeSecretName("kv/" + name)
	data, err := c.accessLatestSecretVersion(ctx, gcpID)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (c *Client) KVGetKey(ctx context.Context, keyName string) (string, error) {
	ctx = c.withAuditContext(ctx, "keyvault.GetKey")
	resp, err := c.kms.GetPublicKey(ctx, &kmspb.GetPublicKeyRequest{Name: keyName})
	if err != nil {
		return "", MapError(err)
	}
	return resp.GetPem(), nil
}

func (c *Client) KVSign(ctx context.Context, keyName string, digest []byte) ([]byte, error) {
	ctx = c.withAuditContext(ctx, "keyvault.Sign")
	resp, err := c.kms.AsymmetricSign(ctx, &kmspb.AsymmetricSignRequest{
		Name:   keyName,
		Digest: &kmspb.Digest{Digest: &kmspb.Digest_Sha256{Sha256: digest}},
	})
	if err != nil {
		return nil, MapError(err)
	}
	return bytes.Clone(resp.GetSignature()), nil
}

// computeX5tThumbprint computes the 20-byte RFC 7515 §4.1.7 / Azure Key Vault x5t
// thumbprint of a DER-encoded certificate using FIPS 180-4 / RFC 3174 directly.
func computeX5tThumbprint(cer []byte) []byte {
	msgLen := len(cer)
	paddedLen := ((msgLen+8)/64 + 1) * 64
	padded := make([]byte, paddedLen)
	copy(padded, cer)
	padded[msgLen] = 0x80
	binary.BigEndian.PutUint64(padded[paddedLen-8:], uint64(msgLen)*8)

	h0 := uint32(0x67452301)
	h1 := uint32(0xefcdab89)
	h2 := uint32(0x98badcfe)
	h3 := uint32(0x10325476)
	h4 := uint32(0xc3d2e1f0)

	var w [80]uint32
	for offset := 0; offset < paddedLen; offset += 64 {
		block := padded[offset : offset+64]
		for i := 0; i < 16; i++ {
			w[i] = binary.BigEndian.Uint32(block[i*4 : i*4+4])
		}
		for i := 16; i < 80; i++ {
			w[i] = bits.RotateLeft32(w[i-3]^w[i-8]^w[i-14]^w[i-16], 1)
		}

		a, b, c, d, e := h0, h1, h2, h3, h4
		for i := 0; i < 80; i++ {
			var f, k uint32
			switch {
			case i < 20:
				f = (b & c) | (^b & d)
				k = 0x5a827999
			case i < 40:
				f = b ^ c ^ d
				k = 0x6ed9eba1
			case i < 60:
				f = (b & c) | (b & d) | (c & d)
				k = 0x8f1bbcdc
			default:
				f = b ^ c ^ d
				k = 0xca62c1d6
			}
			temp := bits.RotateLeft32(a, 5) + f + e + k + w[i]
			e = d
			d = c
			c = bits.RotateLeft32(b, 30)
			b = a
			a = temp
		}

		h0 += a
		h1 += b
		h2 += c
		h3 += d
		h4 += e
	}

	out := make([]byte, 20)
	binary.BigEndian.PutUint32(out[0:4], h0)
	binary.BigEndian.PutUint32(out[4:8], h1)
	binary.BigEndian.PutUint32(out[8:12], h2)
	binary.BigEndian.PutUint32(out[12:16], h3)
	binary.BigEndian.PutUint32(out[16:20], h4)
	return out
}

func (c *Client) KVGetCertificate(ctx context.Context, name string) (cer []byte, x5t []byte, err error) {
	ctx = c.withAuditContext(ctx, "keyvault.GetCertificate")
	_, gcpID := NormalizeSecretName("cert/" + name)
	cer, err = c.accessLatestSecretVersion(ctx, gcpID)
	if err != nil {
		return nil, nil, err
	}
	// Azure Key Vault x5t thumbprint is defined as the SHA-1 digest of the DER-encoded certificate.
	return cer, computeX5tThumbprint(cer), nil
}

func (c *Client) fetchAppConfigLatest(ctx context.Context, key, label string) (*ConfigurationSetting, error) {
	gcpID := AppConfigSecretID(key, label)
	resp, err := c.base.Native().AccessSecretVersion(ctx, &secretmanagerpb.AccessSecretVersionRequest{
		Name: fmt.Sprintf("projects/%s/secrets/%s/versions/latest", c.projectID, gcpID),
	})
	if isGRPCCode(err, codes.NotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, MapError(err)
	}
	var out ConfigurationSetting
	if err := json.Unmarshal(resp.GetPayload().GetData(), &out); err != nil {
		return nil, fmt.Errorf("secretskms: malformed appconfig payload: %w", err)
	}
	if out.ContentType == "" {
		out.ContentType = "text/plain"
	}
	return &out, nil
}

func (c *Client) appConfigLabels(setting ConfigurationSetting) map[string]string {
	locked := "false"
	if setting.ReadOnly {
		locked = "true"
	}
	labels := map[string]string{"bridge_locked": locked}
	if setting.Label != "" {
		labels["appconfig_label"] = sanitizeAppConfigLabel(setting.Label)
	}
	return labels
}

func (c *Client) persistAppConfigSetting(ctx context.Context, setting ConfigurationSetting, ensureSecret bool) error {
	gcpID := AppConfigSecretID(setting.Key, setting.Label)
	labels := c.appConfigLabels(setting)
	if ensureSecret {
		if err := c.createSecretContainer(ctx, gcpID, labels, true); err != nil {
			return err
		}
	}
	payload, err := json.Marshal(setting)
	if err != nil {
		return err
	}
	_, err = c.addSecretVersion(ctx, gcpID, payload)
	if !ensureSecret && errors.Is(err, ErrNotFound) {
		if createErr := c.createSecretContainer(ctx, gcpID, labels, true); createErr != nil {
			return createErr
		}
		_, err = c.addSecretVersion(ctx, gcpID, payload)
	}
	return err
}

func (c *Client) SetConfigurationSetting(ctx context.Context, setting ConfigurationSetting, ifMatchETag *string) (ConfigurationSetting, error) {
	ctx = c.withAuditContext(ctx, "appconfig.SetConfigurationSetting")
	cur, err := c.fetchAppConfigLatest(ctx, setting.Key, setting.Label)
	if err != nil {
		return ConfigurationSetting{}, err
	}
	if cur != nil {
		if cur.ReadOnly {
			return ConfigurationSetting{}, fmt.Errorf("%w: setting %q is locked", ErrConflict, setting.Key)
		}
		if ifMatchETag != nil && cur.ETag != *ifMatchETag {
			return ConfigurationSetting{}, fmt.Errorf("%w: ETag mismatch", ErrPreconditionFailed)
		}
	} else if ifMatchETag != nil {
		return ConfigurationSetting{}, fmt.Errorf("%w: ETag mismatch", ErrPreconditionFailed)
	}

	next := setting
	if next.ContentType == "" {
		next.ContentType = "text/plain"
	}
	next.ETag = randomHex(16)
	next.ReadOnly = false
	if setting.Tags != nil {
		next.Tags = make(map[string]string, len(setting.Tags))
		for k, v := range setting.Tags {
			next.Tags[k] = v
		}
	}
	if err := c.persistAppConfigSetting(ctx, next, cur == nil); err != nil {
		return ConfigurationSetting{}, err
	}
	return next, nil
}

func (c *Client) GetConfigurationSetting(ctx context.Context, key, label string, ifNoneMatchETag *string) (*ConfigurationSetting, error) {
	ctx = c.withAuditContext(ctx, "appconfig.GetConfigurationSetting")
	cur, err := c.fetchAppConfigLatest(ctx, key, label)
	if err != nil {
		return nil, err
	}
	if cur == nil {
		return nil, fmt.Errorf("%w: setting %q not found", ErrNotFound, key)
	}
	if ifNoneMatchETag != nil && cur.ETag == *ifNoneMatchETag {
		return nil, nil
	}
	return cur, nil
}

func (c *Client) SetReadOnly(ctx context.Context, key, label string, readOnly bool) (ConfigurationSetting, error) {
	ctx = c.withAuditContext(ctx, "appconfig.SetReadOnly")
	cur, err := c.fetchAppConfigLatest(ctx, key, label)
	if err != nil {
		return ConfigurationSetting{}, err
	}
	if cur == nil {
		return ConfigurationSetting{}, fmt.Errorf("%w: setting %q not found", ErrNotFound, key)
	}
	updated := *cur
	updated.ETag = randomHex(16)
	updated.ReadOnly = readOnly
	if err := c.persistAppConfigSetting(ctx, updated, false); err != nil {
		return ConfigurationSetting{}, err
	}
	return updated, nil
}

func (c *Client) DeleteConfigurationSetting(ctx context.Context, key, label string) error {
	ctx = c.withAuditContext(ctx, "appconfig.DeleteConfigurationSetting")
	cur, err := c.fetchAppConfigLatest(ctx, key, label)
	if err != nil {
		return err
	}
	if cur == nil {
		return nil
	}
	if cur.ReadOnly {
		return fmt.Errorf("%w: setting %q is locked", ErrConflict, key)
	}
	err = c.base.Native().DeleteSecret(ctx, &secretmanagerpb.DeleteSecretRequest{
		Name: fmt.Sprintf("projects/%s/secrets/%s", c.projectID, AppConfigSecretID(key, label)),
	})
	if isGRPCCode(err, codes.NotFound) {
		return nil
	}
	return MapError(err)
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
		case codes.AlreadyExists:
			return fmt.Errorf("%w: %v", ErrExists, err)
		case codes.FailedPrecondition:
			return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrBusy, err)
		default:
			return err
		}
	}
	return err
}
