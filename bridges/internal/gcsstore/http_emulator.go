package gcsstore

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"log/slog"
	"maps"
	"mime/multipart"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	metaTagPrefix      = "_bridge_tag_"
	metaChkCRC32       = "_bridge_chk_crc32"
	metaChkCRC32C      = "_bridge_chk_crc32c"
	metaChkCRC64NVME   = "_bridge_chk_crc64nvme"
	metaChkCRC64Azure  = "_bridge_chk_crc64azure"
	metaChkSHA1        = "_bridge_chk_sha1"
	metaChkSHA256      = "_bridge_chk_sha256"
	metaChkMD5         = "_bridge_chk_md5"
	metaETagOverride   = "_bridge_etag"
	metaRetMode        = "_bridge_ret_mode"
	metaRetUntil       = "_bridge_ret_until"
	metaLegalHold      = "_bridge_legal_hold"
	metaContentEnc     = "_bridge_ce"
	metaContentDisp    = "_bridge_cd"
	metaContentLang    = "_bridge_cl"
	metaCacheControl   = "_bridge_cc"
	metaMetageneration = "_bridge_metagen"
	metaStorageClass   = "_bridge_sc"
	metaS3StorageClass = "_bridge_s3_sc"
)

func isManagedBridgeMetaKey(k string) bool {
	if strings.HasPrefix(k, metaTagPrefix) {
		return true
	}
	switch k {
	case metaChkCRC32, metaChkCRC32C, metaChkCRC64NVME, metaChkCRC64Azure,
		metaChkSHA1, metaChkSHA256, metaChkMD5, metaETagOverride,
		metaRetMode, metaRetUntil, metaLegalHold,
		metaContentEnc, metaContentDisp, metaContentLang, metaCacheControl,
		metaMetageneration, metaStorageClass, metaS3StorageClass:
		return true
	default:
		return false
	}
}

// ComposeTree performs a balanced 32-ary compose tree over b so compose lists
// exceeding GCS's 32-source-object limit succeed cleanly and remove intermediates.
func ComposeTree(ctx context.Context, b Backend, in ComposeInput) (ObjectMetadata, error) {
	if len(in.Sources) == 0 {
		return ObjectMetadata{}, ErrInvalidArgument
	}
	if len(in.Sources) <= MaxComposeSources {
		return b.ComposeObjects(ctx, in)
	}

	var intermediates []ComposeSource
	cleanup := func() {
		for _, tmp := range intermediates {
			_, _ = b.DeleteObject(ctx, DeleteObjectInput{
				Bucket:     tmp.Bucket,
				Name:       tmp.Name,
				HardDelete: true,
			})
		}
	}
	defer cleanup()

	layer := append([]ComposeSource(nil), in.Sources...)
	level := 0
	for len(layer) > MaxComposeSources {
		var next []ComposeSource
		for i := 0; i < len(layer); i += MaxComposeSources {
			end := i + MaxComposeSources
			if end > len(layer) {
				end = len(layer)
			}
			tmpName := fmt.Sprintf("%scompose/%d/%d-%d", StagingPrefix, time.Now().UnixNano(), level, i/MaxComposeSources)
			_, err := b.ComposeObjects(ctx, ComposeInput{
				Bucket:      in.Bucket,
				DestName:    tmpName,
				Sources:     layer[i:end],
				ContentType: in.ContentType,
			})
			if err != nil {
				return ObjectMetadata{}, err
			}
			src := ComposeSource{Bucket: in.Bucket, Name: tmpName}
			intermediates = append(intermediates, src)
			next = append(next, src)
		}
		layer = next
		level++
	}

	// Only propagate IfGenerationMatchZero on the final compose writing in.DestName,
	// never on intermediate staging compose objects.
	finalIn := in
	finalIn.Sources = layer
	return b.ComposeObjects(ctx, finalIn)
}

const (
	defaultControlTimeout = 30 * time.Second
	liveSeedBucketTimeout = 5 * time.Second
)

type httpStatusError struct {
	status int
	msg    string
}

func (e *httpStatusError) Error() string { return e.msg }

func isTransientStartupError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(err, ErrTooManyRequests) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && !errors.Is(urlErr.Err, context.Canceled) {
		return true
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) && statusErr.status >= 500 && statusErr.status < 600 {
		return true
	}
	return false
}

func defaultEmulatorHTTPClient() *http.Client {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	return &http.Client{Transport: tr}
}

func withControlTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultControlTimeout)
}

// Config selects either HTTP GCS JSON API (STORAGE_EMULATOR_HOST / real GCS)
// or the in-memory GCS-parity backend.
type Config struct {
	EmulatorEndpoint string
	ProjectID        string
	DriverOverride   string
	MockGCPEndpoint  string
	HTTPClient       *http.Client
	TokenProvider    func(context.Context) (string, error)
	SeedBuckets      []string
	SeedLockBuckets  []string
	AutoProvisionDev bool
	Logger           *slog.Logger
}

const multipartUploadBufferLimit = 8 << 20 // 8 MiB

func readBodySnippet(r io.Reader) string {
	if r == nil {
		return ""
	}
	b, _ := io.ReadAll(io.LimitReader(r, 4096))
	return strings.TrimSpace(string(b))
}

func accessDeniedErr(r io.Reader) error {
	if snippet := readBodySnippet(r); snippet != "" {
		return fmt.Errorf("%w: %s", ErrAccessDenied, snippet)
	}
	return ErrAccessDenied
}

func mapUploadHTTPError(resp *http.Response) error {
	switch resp.StatusCode {
	case http.StatusNotFound:
		return ErrBucketNotFound
	case http.StatusForbidden:
		return accessDeniedErr(resp.Body)
	case http.StatusPreconditionFailed:
		return ErrPreconditionFailed
	case http.StatusTooManyRequests:
		return ErrTooManyRequests
	default:
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("gcsstore: put object: status %d: %s", resp.StatusCode, string(b))
	}
}

func computeChecksumsAndSizeFromReader(r io.Reader) (int64, Checksums, error) {
	hMD5 := md5.New()
	hSHA1 := sha1.New()
	hSHA256 := sha256.New()
	hCRC32 := crc32.NewIEEE()
	hCRC32C := crc32.New(crc32cTable)
	hCRC64 := crc64.New(crc64nvmeTable)
	mw := io.MultiWriter(hMD5, hSHA1, hSHA256, hCRC32, hCRC32C, hCRC64)
	buf := make([]byte, streamBufSize)
	n, err := io.CopyBuffer(mw, r, buf)
	if err != nil {
		return 0, Checksums{}, err
	}
	return n, finalizeChecksums(hMD5.Sum(nil), hSHA1.Sum(nil), hSHA256.Sum(nil), hCRC32.Sum32(), hCRC32C.Sum32(), hCRC64.Sum64()), nil
}

// NewBackend constructs a Backend from cfg, pre-seeding configured default buckets.
func NewBackend(ctx context.Context, cfg Config) (Backend, error) {
	var b Backend
	ep := strings.TrimSpace(cfg.EmulatorEndpoint)
	if ep == "" {
		ep = strings.TrimSpace(os.Getenv("STORAGE_EMULATOR_HOST"))
	}
	proj := strings.TrimSpace(cfg.ProjectID)
	if proj == "" {
		proj = strings.TrimSpace(os.Getenv("GCP_PROJECT_ID"))
	}
	if proj == "" {
		proj = strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_PROJECT"))
	}
	driver := strings.ToLower(strings.TrimSpace(cfg.DriverOverride))
	if driver == "" {
		driver = strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")))
	}
	mockEP := strings.TrimSpace(cfg.MockGCPEndpoint)
	if mockEP == "" {
		mockEP = strings.TrimSpace(os.Getenv("MOCKGCP_ENDPOINT"))
	}

	isLiveGCS := false
	if ep == "" && proj != "" && driver != "memory" && mockEP == "" {
		ep = "https://storage.googleapis.com"
		isLiveGCS = true
	} else if strings.HasPrefix(strings.ToLower(strings.TrimRight(ep, "/")), "https://storage.googleapis.com") {
		isLiveGCS = true
	}

	if ep != "" {
		if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			ep = "http://" + ep
		}
		hc := cfg.HTTPClient
		if hc == nil {
			hc = defaultEmulatorHTTPClient()
		}
		if proj == "" {
			proj = "e2e-project"
		}
		hb := NewHTTPEmulatorBackend(ep, proj, hc)
		if isLiveGCS {
			hb.useADC = true
			hb.tokenProvider = cfg.TokenProvider
		}
		b = hb
	} else {
		b = NewMemoryBackend()
	}

	if ctx == nil {
		ctx = context.Background()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	totalSeeds := len(cfg.SeedBuckets) + len(cfg.SeedLockBuckets)
	seedOne := func(name string, lockEnabled bool) error {
		if strings.TrimSpace(name) == "" {
			return nil
		}
		seedCtx := ctx
		var cancel context.CancelFunc
		if isLiveGCS {
			seedCtx, cancel = context.WithTimeout(ctx, liveSeedBucketTimeout)
		} else {
			cancel = func() {}
		}
		defer cancel()

		var err error
		if isLiveGCS && !cfg.AutoProvisionDev {
			_, err = b.HeadBucket(seedCtx, name)
		} else {
			_, err = b.EnsureBucket(seedCtx, name, lockEnabled)
		}
		if err != nil {
			if isLiveGCS && totalSeeds > 1 && (name == "test-bucket" || name == "testcontainer") {
				return nil
			}
			if isLiveGCS && ctx.Err() == nil && isTransientStartupError(err) {
				logger.Warn(
					"gcsstore: live GCS bucket pre-seed encountered transient startup error; continuing startup",
					"bucket", name,
					"lock_enabled", lockEnabled,
					"auto_provision_dev", cfg.AutoProvisionDev,
					"error", err,
				)
				return nil
			}
			return err
		}
		return nil
	}
	for _, name := range cfg.SeedBuckets {
		if err := seedOne(name, false); err != nil {
			return nil, err
		}
	}
	for _, name := range cfg.SeedLockBuckets {
		if err := seedOne(name, true); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// HTTPEmulatorBackend implements Backend against a GCS JSON HTTP endpoint
// (such as fake-gcs-server on STORAGE_EMULATOR_HOST or live storage.googleapis.com)
// while storing extended bucket configs (tags, lock, versioning) alongside GCS bucket state.
type HTTPEmulatorBackend struct {
	baseURL       string
	projectID     string
	client        *http.Client
	useADC        bool
	tokenProvider func(context.Context) (string, error)

	adcMu     sync.Mutex
	adcTried  bool
	adcSource oauth2.TokenSource

	mu      sync.RWMutex
	buckets map[string]*BucketInfo
}

// NewHTTPEmulatorBackend creates a GCS JSON HTTP backend targeting baseURL.
func NewHTTPEmulatorBackend(baseURL, projectID string, client *http.Client) *HTTPEmulatorBackend {
	if client == nil {
		client = defaultEmulatorHTTPClient()
	}
	return &HTTPEmulatorBackend{
		baseURL:   strings.TrimRight(baseURL, "/"),
		projectID: projectID,
		client:    client,
		buckets:   make(map[string]*BucketInfo),
	}
}

type gcsBucketJSON struct {
	Name        string            `json:"name"`
	TimeCreated string            `json:"timeCreated,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Versioning  *struct {
		Enabled bool `json:"enabled"`
	} `json:"versioning,omitempty"`
}

type gcsObjectJSON struct {
	Bucket         string            `json:"bucket,omitempty"`
	Name           string            `json:"name,omitempty"`
	Generation     string            `json:"generation,omitempty"`
	Metageneration string            `json:"metageneration,omitempty"`
	Size           string            `json:"size,omitempty"`
	ContentType    string            `json:"contentType,omitempty"`
	Md5Hash        string            `json:"md5Hash,omitempty"`
	Crc32c         string            `json:"crc32c,omitempty"`
	Etag           string            `json:"etag,omitempty"`
	StorageClass   string            `json:"storageClass,omitempty"`
	TimeCreated    string            `json:"timeCreated,omitempty"`
	Updated        string            `json:"updated,omitempty"`
	CustomTime     string            `json:"customTime,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
}

func (h *HTTPEmulatorBackend) adcToken(ctx context.Context) string {
	if h.tokenProvider != nil {
		if tok, err := h.tokenProvider(ctx); err == nil {
			return strings.TrimSpace(tok)
		}
		return ""
	}
	h.adcMu.Lock()
	if !h.adcTried {
		h.adcTried = true
		if ts, err := google.DefaultTokenSource(context.Background(), gcpclient.DefaultCloudPlatformScope); err == nil {
			h.adcSource = ts
		}
	}
	ts := h.adcSource
	h.adcMu.Unlock()
	if ts == nil {
		return ""
	}
	tok, err := ts.Token()
	if err != nil || tok == nil {
		return ""
	}
	return strings.TrimSpace(tok.AccessToken)
}

func (h *HTTPEmulatorBackend) doReq(ctx context.Context, method, rawURL string, body io.Reader, headers map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok && tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	} else if h.useADC {
		if tok := h.adcToken(ctx); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok && reason != "" {
		req.Header.Set("X-Goog-Request-Reason", reason)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return h.client.Do(req)
}

func (h *HTTPEmulatorBackend) CreateBucket(ctx context.Context, bucket string, lockEnabled bool) (BucketInfo, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	payload, _ := json.Marshal(map[string]any{"name": bucket})
	u := fmt.Sprintf("%s/storage/v1/b?project=%s", h.baseURL, url.QueryEscape(h.projectID))
	resp, err := h.doReq(ctx, http.MethodPost, u, bytes.NewReader(payload), map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return BucketInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return BucketInfo{}, ErrBucketAlreadyExists
	}
	if resp.StatusCode == http.StatusForbidden {
		return BucketInfo{}, accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return BucketInfo{}, ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return BucketInfo{}, &httpStatusError{
			status: resp.StatusCode,
			msg:    fmt.Sprintf("gcsstore: create bucket %s: status %d: %s", bucket, resp.StatusCode, string(b)),
		}
	}
	info := BucketInfo{
		Name:       bucket,
		Created:    time.Now().UTC(),
		ObjectLock: BucketLockConfig{Enabled: lockEnabled},
		Tags:       map[string]string{},
	}
	if lockEnabled {
		info.Versioning = "Enabled"
	}
	h.mu.Lock()
	h.buckets[bucket] = &info
	h.mu.Unlock()
	return cloneBucketInfo(info), nil
}

func (h *HTTPEmulatorBackend) EnsureBucket(ctx context.Context, bucket string, lockEnabled bool) (BucketInfo, error) {
	info, err := h.HeadBucket(ctx, bucket)
	if err == nil {
		if lockEnabled && !info.ObjectLock.Enabled {
			_ = h.SetBucketObjectLock(ctx, bucket, BucketLockConfig{Enabled: true})
			info.ObjectLock.Enabled = true
			info.Versioning = "Enabled"
		}
		return info, nil
	}
	if errors.Is(err, ErrBucketNotFound) {
		created, cerr := h.CreateBucket(ctx, bucket, lockEnabled)
		if errors.Is(cerr, ErrBucketAlreadyExists) {
			return h.HeadBucket(ctx, bucket)
		}
		return created, cerr
	}
	return BucketInfo{}, err
}

func (h *HTTPEmulatorBackend) HeadBucket(ctx context.Context, bucket string) (BucketInfo, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	u := fmt.Sprintf("%s/storage/v1/b/%s", h.baseURL, url.PathEscape(bucket))
	resp, err := h.doReq(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return BucketInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return BucketInfo{}, ErrBucketNotFound
	}
	if resp.StatusCode == http.StatusForbidden {
		return BucketInfo{}, accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return BucketInfo{}, ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return BucketInfo{}, &httpStatusError{
			status: resp.StatusCode,
			msg:    fmt.Sprintf("gcsstore: head bucket %s: status %d", bucket, resp.StatusCode),
		}
	}
	var gb gcsBucketJSON
	_ = json.NewDecoder(resp.Body).Decode(&gb)

	h.mu.RLock()
	cached, ok := h.buckets[bucket]
	h.mu.RUnlock()
	if ok {
		return cloneBucketInfo(*cached), nil
	}
	created := time.Now().UTC()
	if t, perr := time.Parse(time.RFC3339Nano, gb.TimeCreated); perr == nil {
		created = t
	}
	info := BucketInfo{
		Name:    bucket,
		Created: created,
		Tags:    cloneMap(gb.Labels),
	}
	if gb.Versioning != nil && gb.Versioning.Enabled {
		info.Versioning = "Enabled"
	}
	h.mu.Lock()
	h.buckets[bucket] = &info
	h.mu.Unlock()
	return cloneBucketInfo(info), nil
}

func (h *HTTPEmulatorBackend) DeleteBucket(ctx context.Context, bucket string) error {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	u := fmt.Sprintf("%s/storage/v1/b/%s", h.baseURL, url.PathEscape(bucket))
	resp, err := h.doReq(ctx, http.MethodDelete, u, nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return ErrBucketNotFound
	case http.StatusForbidden:
		return accessDeniedErr(resp.Body)
	case http.StatusConflict, http.StatusPreconditionFailed:
		return ErrBucketNotEmpty
	case http.StatusTooManyRequests:
		return ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("gcsstore: delete bucket %s: status %d", bucket, resp.StatusCode)
	}
	h.mu.Lock()
	delete(h.buckets, bucket)
	h.mu.Unlock()
	return nil
}

func (h *HTTPEmulatorBackend) ListBuckets(ctx context.Context) ([]BucketInfo, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	u := fmt.Sprintf("%s/storage/v1/b?project=%s", h.baseURL, url.QueryEscape(h.projectID))
	resp, err := h.doReq(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return nil, accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("gcsstore: list buckets: status %d", resp.StatusCode)
	}
	var out struct {
		Items []gcsBucketJSON `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	res := make([]BucketInfo, 0, len(out.Items))
	for _, it := range out.Items {
		res = append(res, BucketInfo{Name: it.Name, Tags: cloneMap(it.Labels)})
	}
	return res, nil
}

func (h *HTTPEmulatorBackend) ensureBucketCached(ctx context.Context, bucket string) (*BucketInfo, error) {
	info, err := h.HeadBucket(ctx, bucket)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if b, ok := h.buckets[bucket]; ok {
		return b, nil
	}
	cp := cloneBucketInfo(info)
	h.buckets[bucket] = &cp
	return &cp, nil
}

func (h *HTTPEmulatorBackend) SetBucketVersioning(ctx context.Context, bucket, status string) error {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return err
	}
	h.mu.Lock()
	b.Versioning = status
	h.mu.Unlock()
	return nil
}

func (h *HTTPEmulatorBackend) SetBucketTags(ctx context.Context, bucket string, tags map[string]string) error {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return err
	}
	h.mu.Lock()
	b.Tags = cloneMap(tags)
	h.mu.Unlock()
	return nil
}

func (h *HTTPEmulatorBackend) GetBucketTags(ctx context.Context, bucket string) (map[string]string, error) {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return nil, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return cloneMap(b.Tags), nil
}

func (h *HTTPEmulatorBackend) SetBucketObjectLock(ctx context.Context, bucket string, cfg BucketLockConfig) error {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return err
	}
	h.mu.Lock()
	b.ObjectLock = cfg
	if cfg.Enabled && b.Versioning == "" {
		b.Versioning = "Enabled"
	}
	h.mu.Unlock()
	return nil
}

func (h *HTTPEmulatorBackend) GetBucketObjectLock(ctx context.Context, bucket string) (BucketLockConfig, error) {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return BucketLockConfig{}, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return b.ObjectLock, nil
}

func (h *HTTPEmulatorBackend) SetBucketLifecycle(ctx context.Context, bucket string, raw []byte) error {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return err
	}
	h.mu.Lock()
	b.Lifecycle = bytes.Clone(raw)
	h.mu.Unlock()
	return nil
}

func (h *HTTPEmulatorBackend) GetBucketLifecycle(ctx context.Context, bucket string) ([]byte, error) {
	b, err := h.ensureBucketCached(ctx, bucket)
	if err != nil {
		return nil, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return bytes.Clone(b.Lifecycle), nil
}

func (h *HTTPEmulatorBackend) PutObject(ctx context.Context, in PutObjectInput) (ObjectMetadata, error) {
	bInfo, err := h.HeadBucket(ctx, in.Bucket)
	if err != nil {
		return ObjectMetadata{}, err
	}
	isStaging := strings.HasPrefix(in.Name, StagingPrefix)
	if !isStaging && !in.BypassPrecondition && (in.IfMatch != "" || in.IfUnmodifiedSince != "" || in.IfNoneMatch != "") {
		cur, herr := h.HeadObject(ctx, in.Bucket, in.Name, "")
		if herr != nil && !errors.Is(herr, ErrObjectNotFound) {
			return ObjectMetadata{}, herr
		}
		var metaPtr *ObjectMetadata
		if herr == nil {
			metaPtr = &cur
		}
		if perr := CheckPreconditions(metaPtr, in.IfMatch, in.IfUnmodifiedSince, in.IfNoneMatch, "", true); perr != nil {
			return ObjectMetadata{}, perr
		}
	}

	ct := in.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	ret := cloneRetention(in.Retention)
	if ret == nil && !isStaging && bInfo.ObjectLock.Enabled && bInfo.ObjectLock.DefaultMode != "" {
		until := time.Now().UTC().AddDate(bInfo.ObjectLock.DefaultYears, 0, bInfo.ObjectLock.DefaultDays)
		ret = &ObjectRetention{Mode: bInfo.ObjectLock.DefaultMode, RetainUntil: until}
	}
	sendIfGenMatchZero := in.IfGenerationMatchZero ||
		(!isStaging && !in.BypassPrecondition && in.IfMatch == "" && in.IfUnmodifiedSince == "" && strings.TrimSpace(in.IfNoneMatch) == "*")

	src := in.Body
	if src == nil {
		src = bytes.NewReader(nil)
	}

	var (
		useMultipart bool
		mediaReader  io.Reader
		totalSize    int64
		sums         Checksums
		prefixBuf    bytes.Buffer
	)
	if seeker, ok := src.(io.Seeker); ok {
		if startPos, serr := seeker.Seek(0, io.SeekCurrent); serr == nil {
			var n int64
			n, sums, err = computeChecksumsAndSizeFromReader(src)
			if err != nil {
				return ObjectMetadata{}, err
			}
			if verr := verifyExpectedChecksums(sums, in); verr != nil {
				return ObjectMetadata{}, verr
			}
			if _, serr = seeker.Seek(startPos, io.SeekStart); serr != nil {
				return ObjectMetadata{}, serr
			}
			useMultipart = true
			mediaReader = src
			totalSize = n
		}
	}
	if !useMultipart {
		buf := make([]byte, streamBufSize)
		if _, err := io.CopyBuffer(&prefixBuf, io.LimitReader(src, multipartUploadBufferLimit+1), buf); err != nil {
			return ObjectMetadata{}, err
		}
		if int64(prefixBuf.Len()) <= multipartUploadBufferLimit {
			data := prefixBuf.Bytes()
			totalSize = int64(len(data))
			_, sums, err = computeChecksumsAndSizeFromReader(bytes.NewReader(data))
			if err != nil {
				return ObjectMetadata{}, err
			}
			if verr := verifyExpectedChecksums(sums, in); verr != nil {
				return ObjectMetadata{}, verr
			}
			useMultipart = true
			mediaReader = bytes.NewReader(data)
		}
	}

	if useMultipart {
		metaMap := encodeAuxMetadata(in.Metadata, in.Tags, sums, in.ETagOverride, ret, in.LegalHold,
			in.ContentEncoding, in.ContentDisposition, in.ContentLanguage, in.CacheControl, 0, in.S3StorageClass)
		part1Payload := struct {
			Name         string            `json:"name"`
			ContentType  string            `json:"contentType,omitempty"`
			StorageClass string            `json:"storageClass,omitempty"`
			Metadata     map[string]string `json:"metadata,omitempty"`
		}{
			Name:         in.Name,
			ContentType:  ct,
			StorageClass: in.StorageClass,
			Metadata:     metaMap,
		}
		part1JSON, err := json.Marshal(part1Payload)
		if err != nil {
			return ObjectMetadata{}, err
		}

		var mpPrefix bytes.Buffer
		mw := multipart.NewWriter(&mpPrefix)
		p1, err := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
		if err != nil {
			return ObjectMetadata{}, err
		}
		if _, err := p1.Write(part1JSON); err != nil {
			return ObjectMetadata{}, err
		}
		if _, err := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {ct}}); err != nil {
			return ObjectMetadata{}, err
		}
		mpSuffix := "\r\n--" + mw.Boundary() + "--\r\n"
		mpBody := io.MultiReader(&mpPrefix, mediaReader, strings.NewReader(mpSuffix))

		u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=multipart", h.baseURL, url.PathEscape(in.Bucket))
		if sendIfGenMatchZero {
			u += "&ifGenerationMatch=0"
		} else if in.IfGenerationMatch != nil {
			u += fmt.Sprintf("&ifGenerationMatch=%d", *in.IfGenerationMatch)
		}
		if in.IfMetagenerationMatch != nil {
			u += fmt.Sprintf("&ifMetagenerationMatch=%d", *in.IfMetagenerationMatch)
		}
		resp, err := h.doReq(ctx, http.MethodPost, u, mpBody, map[string]string{
			"Content-Type": "multipart/related; boundary=" + mw.Boundary(),
		})
		if err != nil {
			return ObjectMetadata{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return ObjectMetadata{}, mapUploadHTTPError(resp)
		}

		var goj gcsObjectJSON
		_ = json.NewDecoder(resp.Body).Decode(&goj)

		// Safety fallback for emulators (e.g. fake-gcs-server:1.52.2) that ignore storageClass on uploadType=multipart.
		if in.StorageClass != "" && !strings.EqualFold(in.StorageClass, "STANDARD") &&
			goj.StorageClass != "" && !strings.EqualFold(goj.StorageClass, in.StorageClass) {
			rewritten, rerr := h.rewriteObjectStorageClass(ctx, in.Bucket, in.Name, in.StorageClass)
			if rerr != nil {
				return ObjectMetadata{}, rerr
			}
			if !rewritten {
				patched, perr := h.patchObjectMetadata(ctx, in.Bucket, in.Name, "", map[string]string{metaStorageClass: in.StorageClass}, nil)
				if perr != nil {
					return ObjectMetadata{}, perr
				}
				if patched.Generation != "" {
					goj.Generation = patched.Generation
				}
				if patched.Metageneration != "" {
					goj.Metageneration = patched.Metageneration
				}
				if patched.Updated != "" {
					goj.Updated = patched.Updated
				}
			}
		}

		return fromGCSObjectJSON(in.Bucket, in.Name, goj, totalSize, sums, in.ETagOverride, in.Metadata, in.Tags, ret, in.LegalHold, in), nil
	}

	// Non-seekable stream > 8 MiB: stream O(1) directly into uploadType=media via io.Pipe while hashing on the fly.
	fullSrc := io.MultiReader(bytes.NewReader(prefixBuf.Bytes()), src)
	hMD5 := md5.New()
	hSHA1 := sha1.New()
	hSHA256 := sha256.New()
	hCRC32 := crc32.NewIEEE()
	hCRC32C := crc32.New(crc32cTable)
	hCRC64 := crc64.New(crc64nvmeTable)

	pr, pw := io.Pipe()
	type digestResult struct {
		size int64
		sums Checksums
		err  error
	}
	digestCh := make(chan digestResult, 1)
	go func() {
		mw := io.MultiWriter(pw, hMD5, hSHA1, hSHA256, hCRC32, hCRC32C, hCRC64)
		buf := make([]byte, streamBufSize)
		n, copyErr := io.CopyBuffer(mw, fullSrc, buf)
		if copyErr != nil {
			_ = pw.CloseWithError(copyErr)
			digestCh <- digestResult{err: copyErr}
			return
		}
		_ = pw.Close()
		s := finalizeChecksums(hMD5.Sum(nil), hSHA1.Sum(nil), hSHA256.Sum(nil), hCRC32.Sum32(), hCRC32C.Sum32(), hCRC64.Sum64())
		digestCh <- digestResult{size: n, sums: s}
	}()

	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s",
		h.baseURL, url.PathEscape(in.Bucket), url.QueryEscape(in.Name))
	if sendIfGenMatchZero {
		u += "&ifGenerationMatch=0"
	} else if in.IfGenerationMatch != nil {
		u += fmt.Sprintf("&ifGenerationMatch=%d", *in.IfGenerationMatch)
	}
	if in.IfMetagenerationMatch != nil {
		u += fmt.Sprintf("&ifMetagenerationMatch=%d", *in.IfMetagenerationMatch)
	}
	resp, err := h.doReq(ctx, http.MethodPost, u, pr, map[string]string{"Content-Type": ct})
	if err != nil {
		_ = pr.Close()
		<-digestCh
		return ObjectMetadata{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_ = pr.Close()
		<-digestCh
		return ObjectMetadata{}, mapUploadHTTPError(resp)
	}
	dr := <-digestCh
	if dr.err != nil {
		return ObjectMetadata{}, dr.err
	}

	if verr := verifyExpectedChecksums(dr.sums, in); verr != nil {
		_, _ = h.DeleteObject(ctx, DeleteObjectInput{Bucket: in.Bucket, Name: in.Name, HardDelete: true})
		return ObjectMetadata{}, verr
	}

	var goj gcsObjectJSON
	_ = json.NewDecoder(resp.Body).Decode(&goj)

	metaMap := encodeAuxMetadata(in.Metadata, in.Tags, dr.sums, in.ETagOverride, ret, in.LegalHold,
		in.ContentEncoding, in.ContentDisposition, in.ContentLanguage, in.CacheControl, 0, in.S3StorageClass)

	if in.StorageClass != "" && !strings.EqualFold(in.StorageClass, "STANDARD") {
		rewritten, rerr := h.rewriteObjectStorageClass(ctx, in.Bucket, in.Name, in.StorageClass)
		if rerr != nil {
			return ObjectMetadata{}, rerr
		}
		if !rewritten {
			metaMap[metaStorageClass] = in.StorageClass
		}
	}

	if len(metaMap) > 0 {
		patched, err := h.patchObjectMetadata(ctx, in.Bucket, in.Name, goj.ContentType, metaMap, nil)
		if err != nil {
			return ObjectMetadata{}, err
		}
		if patched.Generation != "" {
			goj.Generation = patched.Generation
		}
		if patched.Metageneration != "" {
			goj.Metageneration = patched.Metageneration
		}
		if patched.Updated != "" {
			goj.Updated = patched.Updated
		}
	}

	return fromGCSObjectJSON(in.Bucket, in.Name, goj, dr.size, dr.sums, in.ETagOverride, in.Metadata, in.Tags, ret, in.LegalHold, in), nil
}

func (h *HTTPEmulatorBackend) rewriteObjectStorageClass(ctx context.Context, bucket, name, storageClass string) (bool, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	payload, _ := json.Marshal(map[string]any{"storageClass": storageClass})
	baseU := fmt.Sprintf("%s/storage/v1/b/%s/o/%s/rewriteTo/b/%s/o/%s",
		h.baseURL, url.PathEscape(bucket), url.PathEscape(name), url.PathEscape(bucket), url.PathEscape(name))
	rewriteToken := ""
	for {
		u := baseU
		if rewriteToken != "" {
			u += "?rewriteToken=" + url.QueryEscape(rewriteToken)
		}
		resp, err := h.doReq(ctx, http.MethodPost, u, bytes.NewReader(payload), map[string]string{"Content-Type": "application/json"})
		if err != nil {
			return false, err
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return false, nil
		case http.StatusTooManyRequests:
			return false, ErrTooManyRequests
		case http.StatusPreconditionFailed:
			return false, ErrPreconditionFailed
		case http.StatusForbidden:
			snippet := strings.TrimSpace(string(body))
			if len(snippet) > 4096 {
				snippet = snippet[:4096]
			}
			if snippet != "" {
				return false, fmt.Errorf("%w: %s", ErrAccessDenied, snippet)
			}
			return false, ErrAccessDenied
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := strings.TrimSpace(string(body))
			if len(snippet) > 4096 {
				snippet = snippet[:4096]
			}
			return false, &httpStatusError{
				status: resp.StatusCode,
				msg:    fmt.Sprintf("gcsstore: rewrite storage class %s/%s: status %d: %s", bucket, name, resp.StatusCode, snippet),
			}
		}
		var rr struct {
			Done         bool          `json:"done"`
			RewriteToken string        `json:"rewriteToken"`
			Resource     gcsObjectJSON `json:"resource"`
		}
		if err := json.Unmarshal(body, &rr); err != nil {
			return true, nil
		}
		if rr.Done || rr.RewriteToken == "" {
			if rr.Done && rr.Resource.StorageClass != "" && !strings.EqualFold(rr.Resource.StorageClass, storageClass) {
				return false, nil
			}
			return true, nil
		}
		rewriteToken = rr.RewriteToken
	}
}

func (h *HTTPEmulatorBackend) patchObjectMetadata(ctx context.Context, bucket, name, contentType string, meta, prevMeta map[string]string, ifMetagenerationMatch ...int64) (gcsObjectJSON, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	metaPatch := make(map[string]any)
	var deletedKeys []string
	for k := range prevMeta {
		if _, ok := meta[k]; !ok && (!strings.HasPrefix(k, "_bridge_") || isManagedBridgeMetaKey(k)) {
			metaPatch[k] = nil
			deletedKeys = append(deletedKeys, k)
		}
	}
	for k, v := range meta {
		metaPatch[k] = v
	}
	patch := make(map[string]any, 2)
	if len(metaPatch) > 0 {
		patch["metadata"] = metaPatch
	}
	if contentType != "" {
		patch["contentType"] = contentType
	}
	if len(patch) == 0 {
		return gcsObjectJSON{}, nil
	}
	raw, _ := json.Marshal(patch)
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", h.baseURL, url.PathEscape(bucket), url.PathEscape(name))
	if len(ifMetagenerationMatch) > 0 {
		u += fmt.Sprintf("?ifMetagenerationMatch=%d", ifMetagenerationMatch[0])
	}
	resp, err := h.doReq(ctx, http.MethodPatch, u, bytes.NewReader(raw), map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return gcsObjectJSON{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return gcsObjectJSON{}, gcsMetadataHTTPError("patch", bucket, name, resp.StatusCode, resp.Body)
	}
	var out gcsObjectJSON
	_ = json.NewDecoder(resp.Body).Decode(&out)

	// Local GCS emulators (e.g. fake-gcs-server) coerce JSON null values in PATCH metadata
	// to "" instead of deleting keys; fall back to PUT full-metadata replacement if needed.
	isLiveEndpoint := h.useADC || strings.HasPrefix(strings.ToLower(h.baseURL), "https://storage.googleapis.com")
	if !isLiveEndpoint && len(deletedKeys) > 0 && out.Metadata != nil {
		needsPut := false
		for _, k := range deletedKeys {
			if _, stillPresent := out.Metadata[k]; stillPresent {
				needsPut = true
				break
			}
		}
		if needsPut {
			fullMeta := make(map[string]string)
			for k, v := range prevMeta {
				if strings.HasPrefix(k, "_bridge_") && !isManagedBridgeMetaKey(k) {
					fullMeta[k] = v
				}
			}
			for k, v := range meta {
				fullMeta[k] = v
			}
			putBody := map[string]any{"metadata": fullMeta}
			if contentType != "" {
				putBody["contentType"] = contentType
			}
			putRaw, _ := json.Marshal(putBody)
			putResp, perr := h.doReq(ctx, http.MethodPut, u, bytes.NewReader(putRaw), map[string]string{"Content-Type": "application/json"})
			if perr != nil {
				return gcsObjectJSON{}, perr
			}
			defer putResp.Body.Close()
			if putResp.StatusCode < 200 || putResp.StatusCode >= 300 {
				return gcsObjectJSON{}, gcsMetadataHTTPError("put", bucket, name, putResp.StatusCode, putResp.Body)
			}
			var putOut gcsObjectJSON
			if err := json.NewDecoder(putResp.Body).Decode(&putOut); err != nil && !errors.Is(err, io.EOF) {
				return gcsObjectJSON{}, fmt.Errorf("gcsstore: decode put object metadata %s/%s: %w", bucket, name, err)
			}
			return putOut, nil
		}
	}
	return out, nil
}

func gcsMetadataHTTPError(op, bucket, name string, statusCode int, body io.Reader) error {
	b, _ := io.ReadAll(io.LimitReader(body, 4096))
	snippet := strings.TrimSpace(string(b))
	switch statusCode {
	case http.StatusNotFound:
		if snippet != "" {
			return fmt.Errorf("%w: %s", ErrObjectNotFound, snippet)
		}
		return ErrObjectNotFound
	case http.StatusPreconditionFailed:
		if snippet != "" {
			return fmt.Errorf("%w: %s", ErrPreconditionFailed, snippet)
		}
		return ErrPreconditionFailed
	case http.StatusTooManyRequests:
		if snippet != "" {
			return fmt.Errorf("%w: %s", ErrTooManyRequests, snippet)
		}
		return ErrTooManyRequests
	case http.StatusForbidden:
		if snippet != "" {
			return fmt.Errorf("%w: %s", ErrAccessDenied, snippet)
		}
		return ErrAccessDenied
	default:
		return &httpStatusError{
			status: statusCode,
			msg:    fmt.Sprintf("gcsstore: %s object metadata %s/%s: status %d: %s", op, bucket, name, statusCode, snippet),
		}
	}
}

func (h *HTTPEmulatorBackend) HeadObject(ctx context.Context, bucket, name, versionID string) (ObjectMetadata, error) {
	meta, _, _, err := h.headObjectRaw(ctx, bucket, name, versionID)
	return meta, err
}

func (h *HTTPEmulatorBackend) headObjectRaw(ctx context.Context, bucket, name, versionID string) (ObjectMetadata, map[string]string, string, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	if _, err := h.HeadBucket(ctx, bucket); err != nil {
		return ObjectMetadata{}, nil, "", err
	}
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", h.baseURL, url.PathEscape(bucket), url.PathEscape(name))
	if versionID != "" {
		u += "?generation=" + url.QueryEscape(versionID)
	}
	resp, err := h.doReq(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return ObjectMetadata{}, nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMetadata{}, nil, "", ErrObjectNotFound
	}
	if resp.StatusCode == http.StatusForbidden {
		return ObjectMetadata{}, nil, "", accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return ObjectMetadata{}, nil, "", ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObjectMetadata{}, nil, "", fmt.Errorf("gcsstore: head object: status %d", resp.StatusCode)
	}
	var goj gcsObjectJSON
	if err := json.NewDecoder(resp.Body).Decode(&goj); err != nil {
		return ObjectMetadata{}, nil, "", err
	}
	return decodeGCSObjectJSON(bucket, name, goj), goj.Metadata, goj.StorageClass, nil
}

func (h *HTTPEmulatorBackend) GetObject(ctx context.Context, in GetObjectInput) (*GetObjectOutput, error) {
	meta, err := h.HeadObject(ctx, in.Bucket, in.Name, in.VersionID)
	if err != nil {
		return nil, err
	}
	if err := CheckPreconditions(&meta, in.IfMatch, in.IfUnmodifiedSince, in.IfNoneMatch, in.IfModifiedSince, false); err != nil {
		return nil, err
	}
	start, length, partial, err := resolveRange(meta.Size, in.HasRange, in.RangeStart, in.RangeEnd)
	if err != nil {
		if err == ErrInvalidRange {
			return nil, &RangeError{TotalSize: meta.Size}
		}
		return nil, err
	}
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media", h.baseURL, url.PathEscape(in.Bucket), url.PathEscape(in.Name))
	if in.VersionID != "" {
		u += "&generation=" + url.QueryEscape(in.VersionID)
	}
	hdrs := map[string]string{}
	if partial {
		end := start + length - 1
		hdrs["Range"] = fmt.Sprintf("bytes=%d-%d", start, end)
	}
	resp, err := h.doReq(ctx, http.MethodGet, u, nil, hdrs)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, ErrObjectNotFound
	}
	if resp.StatusCode == http.StatusForbidden {
		err := accessDeniedErr(resp.Body)
		_ = resp.Body.Close()
		return nil, err
	}
	if resp.StatusCode == http.StatusPreconditionFailed {
		_ = resp.Body.Close()
		return nil, ErrPreconditionFailed
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		_ = resp.Body.Close()
		return nil, ErrTooManyRequests
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		_ = resp.Body.Close()
		return nil, &RangeError{TotalSize: meta.Size}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("gcsstore: get object: status %d", resp.StatusCode)
	}
	end := int64(0)
	if length > 0 {
		end = start + length - 1
	}
	return &GetObjectOutput{
		Metadata:     meta,
		Body:         resp.Body,
		PartialRange: partial,
		RangeStart:   start,
		RangeEnd:     end,
		TotalSize:    meta.Size,
	}, nil
}

func (h *HTTPEmulatorBackend) DeleteObject(ctx context.Context, in DeleteObjectInput) (DeleteObjectOutput, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	if _, err := h.HeadBucket(ctx, in.Bucket); err != nil {
		return DeleteObjectOutput{}, err
	}
	if !in.HardDelete {
		meta, err := h.HeadObject(ctx, in.Bucket, in.Name, in.VersionID)
		if err == nil && isLocked(meta, time.Now().UTC(), in.BypassGovernance) {
			return DeleteObjectOutput{}, ErrAccessDenied
		}
	}
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", h.baseURL, url.PathEscape(in.Bucket), url.PathEscape(in.Name))
	resp, err := h.doReq(ctx, http.MethodDelete, u, nil, nil)
	if err != nil {
		return DeleteObjectOutput{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return DeleteObjectOutput{}, nil
	}
	if resp.StatusCode == http.StatusForbidden {
		return DeleteObjectOutput{}, accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusPreconditionFailed {
		return DeleteObjectOutput{}, ErrPreconditionFailed
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return DeleteObjectOutput{}, ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DeleteObjectOutput{}, fmt.Errorf("gcsstore: delete object: status %d", resp.StatusCode)
	}
	return DeleteObjectOutput{VersionID: in.VersionID}, nil
}

func (h *HTTPEmulatorBackend) CopyObject(ctx context.Context, in CopyObjectInput) (ObjectMetadata, error) {
	if in.SrcIfMatch != "" || in.SrcIfUnmodifiedSince != "" || in.SrcIfNoneMatch != "" || in.SrcIfModifiedSince != "" {
		srcMeta, err := h.HeadObject(ctx, in.SrcBucket, in.SrcName, in.SrcVersionID)
		if err != nil {
			return ObjectMetadata{}, err
		}
		if err := CheckPreconditions(&srcMeta, in.SrcIfMatch, in.SrcIfUnmodifiedSince, in.SrcIfNoneMatch, in.SrcIfModifiedSince, true); err != nil {
			return ObjectMetadata{}, err
		}
	}
	getOut, err := h.GetObject(ctx, GetObjectInput{
		Bucket:     in.SrcBucket,
		Name:       in.SrcName,
		VersionID:  in.SrcVersionID,
		HasRange:   in.HasSrcRange,
		RangeStart: in.SrcRangeStart,
		RangeEnd:   in.SrcRangeEnd,
	})
	if err != nil {
		return ObjectMetadata{}, err
	}
	defer getOut.Body.Close()

	meta := getOut.Metadata.Metadata
	if in.ReplaceMetadata {
		meta = in.Metadata
	}
	tags := getOut.Metadata.Tags
	if in.ReplaceTags {
		tags = in.Tags
	}
	ct := getOut.Metadata.ContentType
	if in.ContentType != "" {
		ct = in.ContentType
	}
	sc := getOut.Metadata.StorageClass
	s3sc := getOut.Metadata.S3StorageClass
	if in.StorageClass != "" {
		sc = in.StorageClass
		s3sc = in.S3StorageClass
	}
	lh := getOut.Metadata.LegalHold
	if in.LegalHold != nil {
		lh = *in.LegalHold
	}
	return h.PutObject(ctx, PutObjectInput{
		Bucket:             in.DstBucket,
		Name:               in.DstName,
		Body:               getOut.Body,
		ContentType:        ct,
		ContentEncoding:    firstNonEmpty(in.ContentEncoding, getOut.Metadata.ContentEncoding),
		ContentDisposition: firstNonEmpty(in.ContentDisposition, getOut.Metadata.ContentDisposition),
		ContentLanguage:    firstNonEmpty(in.ContentLanguage, getOut.Metadata.ContentLanguage),
		CacheControl:       firstNonEmpty(in.CacheControl, getOut.Metadata.CacheControl),
		StorageClass:       sc,
		S3StorageClass:     s3sc,
		Metadata:           meta,
		Tags:               tags,
		Retention:          in.Retention,
		LegalHold:          lh,
	})
}

func (h *HTTPEmulatorBackend) ComposeObjects(ctx context.Context, in ComposeInput) (ObjectMetadata, error) {
	if len(in.Sources) == 0 {
		return ObjectMetadata{}, ErrInvalidArgument
	}
	if len(in.Sources) > MaxComposeSources {
		return ObjectMetadata{}, ErrTooManyComposeSources
	}
	// Stream compose through GCS compose endpoint when same bucket; fall back to streaming multi-reader if cross-bucket.
	sameBucket := true
	for _, s := range in.Sources {
		if s.Bucket != "" && s.Bucket != in.Bucket {
			sameBucket = false
			break
		}
	}
	if sameBucket {
		type srcObj struct {
			Name string `json:"name"`
		}
		srcs := make([]srcObj, len(in.Sources))
		for i, s := range in.Sources {
			srcs[i] = srcObj{Name: s.Name}
		}
		ct := in.ContentType
		if ct == "" {
			ct = "application/octet-stream"
		}
		destObj := map[string]any{
			"contentType": ct,
		}
		if in.StorageClass != "" {
			destObj["storageClass"] = in.StorageClass
		}
		if len(in.Metadata) > 0 {
			destObj["metadata"] = cloneMap(in.Metadata)
		}
		reqBody, _ := json.Marshal(map[string]any{
			"sourceObjects": srcs,
			"destination":   destObj,
		})
		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s/compose", h.baseURL, url.PathEscape(in.Bucket), url.PathEscape(in.DestName))
		if in.IfGenerationMatchZero && !strings.HasPrefix(in.DestName, StagingPrefix) {
			u += "?ifGenerationMatch=0"
		}
		goj, ok, cerr := func() (gcsObjectJSON, bool, error) {
			cctx, cancel := withControlTimeout(ctx)
			defer cancel()
			resp, err := h.doReq(cctx, http.MethodPost, u, bytes.NewReader(reqBody), map[string]string{"Content-Type": "application/json"})
			if err != nil {
				return gcsObjectJSON{}, false, nil
			}
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusForbidden {
				return gcsObjectJSON{}, false, accessDeniedErr(resp.Body)
			}
			if resp.StatusCode == http.StatusPreconditionFailed {
				return gcsObjectJSON{}, false, ErrPreconditionFailed
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				return gcsObjectJSON{}, false, ErrTooManyRequests
			}
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return gcsObjectJSON{}, false, nil
			}
			var out gcsObjectJSON
			_ = json.NewDecoder(resp.Body).Decode(&out)
			return out, true, nil
		}()
		if cerr != nil {
			return ObjectMetadata{}, cerr
		}
		if ok {
			// Compute checksums streaming from composed object & stamp metadata.
			got, gerr := h.GetObject(ctx, GetObjectInput{Bucket: in.Bucket, Name: in.DestName})
			if gerr == nil {
				sums, serr := computeChecksumsFromReader(got.Body)
				_ = got.Body.Close()
				if serr == nil {
					metaMap := encodeAuxMetadata(in.Metadata, in.Tags, sums, in.ETagOverride, in.Retention, in.LegalHold,
						in.ContentEncoding, in.ContentDisposition, in.ContentLanguage, in.CacheControl, 0, in.S3StorageClass)
					if in.StorageClass != "" && in.StorageClass != "STANDARD" && goj.StorageClass != in.StorageClass {
						rewritten, rerr := h.rewriteObjectStorageClass(ctx, in.Bucket, in.DestName, in.StorageClass)
						if rerr != nil {
							return ObjectMetadata{}, rerr
						}
						if !rewritten {
							metaMap[metaStorageClass] = in.StorageClass
						}
					}
					if len(metaMap) > 0 {
						patched, perr := h.patchObjectMetadata(ctx, in.Bucket, in.DestName, ct, metaMap, nil)
						if perr != nil {
							return ObjectMetadata{}, perr
						}
						if patched.Generation != "" {
							goj.Generation = patched.Generation
						}
						if patched.Metageneration != "" {
							goj.Metageneration = patched.Metageneration
						}
						if patched.Updated != "" {
							goj.Updated = patched.Updated
						}
					}
					size, _ := strconv.ParseInt(goj.Size, 10, 64)
					return fromGCSObjectJSON(in.Bucket, in.DestName, goj, size, sums, in.ETagOverride, in.Metadata, in.Tags, in.Retention, in.LegalHold, PutObjectInput{
						ContentType:        ct,
						ContentEncoding:    in.ContentEncoding,
						ContentDisposition: in.ContentDisposition,
						ContentLanguage:    in.ContentLanguage,
						CacheControl:       in.CacheControl,
						StorageClass:       in.StorageClass,
						S3StorageClass:     in.S3StorageClass,
					}), nil
				}
			}
		}
	}

	// Fallback streaming concatenation via io.Pipe for emulators/cross-bucket.
	pr, pw := io.Pipe()
	go func() {
		buf := make([]byte, streamBufSize)
		for _, src := range in.Sources {
			sb := src.Bucket
			if sb == "" {
				sb = in.Bucket
			}
			got, err := h.GetObject(ctx, GetObjectInput{Bucket: sb, Name: src.Name, VersionID: src.VersionID})
			if err != nil {
				_ = pw.CloseWithError(err)
				return
			}
			_, cerr := io.CopyBuffer(pw, got.Body, buf)
			_ = got.Body.Close()
			if cerr != nil {
				_ = pw.CloseWithError(cerr)
				return
			}
		}
		_ = pw.Close()
	}()
	return h.PutObject(ctx, PutObjectInput{
		Bucket:                in.Bucket,
		Name:                  in.DestName,
		Body:                  pr,
		ContentType:           in.ContentType,
		ContentEncoding:       in.ContentEncoding,
		ContentDisposition:    in.ContentDisposition,
		ContentLanguage:       in.ContentLanguage,
		CacheControl:          in.CacheControl,
		StorageClass:          in.StorageClass,
		S3StorageClass:        in.S3StorageClass,
		Metadata:              in.Metadata,
		Tags:                  in.Tags,
		ETagOverride:          in.ETagOverride,
		Retention:             in.Retention,
		LegalHold:             in.LegalHold,
		IfGenerationMatchZero: in.IfGenerationMatchZero,
		BypassPrecondition:    true,
	})
}

func (h *HTTPEmulatorBackend) UpdateObject(ctx context.Context, in UpdateObjectInput) (ObjectMetadata, error) {
	cur, rawMeta, gcsStorageClass, err := h.headObjectRaw(ctx, in.Bucket, in.Name, in.VersionID)
	if err != nil {
		return ObjectMetadata{}, err
	}
	if in.IfMetagenerationMatch != nil && cur.Metageneration != *in.IfMetagenerationMatch {
		return ObjectMetadata{}, ErrPreconditionFailed
	}
	now := time.Now().UTC()
	if in.ReplaceMetadata {
		cur.Metadata = cloneMap(in.Metadata)
	}
	if in.ReplaceTags {
		cur.Tags = cloneMap(in.Tags)
	}
	storageClassChanged := false
	if in.StorageClass != nil {
		if *in.StorageClass != cur.StorageClass || rawMeta[metaStorageClass] != "" {
			storageClassChanged = true
		}
		cur.StorageClass = *in.StorageClass
		cur.S3StorageClass = ""
	}
	if in.ContentType != nil {
		cur.ContentType = *in.ContentType
	}
	if in.ContentEncoding != nil {
		cur.ContentEncoding = *in.ContentEncoding
	}
	if in.ContentDisposition != nil {
		cur.ContentDisposition = *in.ContentDisposition
	}
	if in.ContentLanguage != nil {
		cur.ContentLanguage = *in.ContentLanguage
	}
	if in.CacheControl != nil {
		cur.CacheControl = *in.CacheControl
	}
	if in.LegalHold != nil {
		cur.LegalHold = *in.LegalHold
	}
	if in.ClearRetention {
		if cur.Retention != nil && cur.Retention.RetainUntil.After(now) {
			if cur.Retention.Mode == RetentionCompliance || !in.BypassGovernance {
				return ObjectMetadata{}, ErrAccessDenied
			}
		}
		cur.Retention = nil
	} else if in.Retention != nil {
		cur.Retention = cloneRetention(in.Retention)
	}
	if !in.SkipMetagenerationBump {
		cur.Metageneration++
	}
	cur.Updated = now
	metaMap := encodeAuxMetadata(cur.Metadata, cur.Tags, cur.Checksums, strings.Trim(cur.ETag, `"`), cur.Retention, cur.LegalHold,
		cur.ContentEncoding, cur.ContentDisposition, cur.ContentLanguage, cur.CacheControl, cur.Metageneration, cur.S3StorageClass)
	if storageClassChanged && in.StorageClass != nil {
		effectiveGCSSC := gcsStorageClass
		if effectiveGCSSC == "" {
			effectiveGCSSC = "STANDARD"
		}
		rewritten := false
		if *in.StorageClass != effectiveGCSSC {
			var rerr error
			rewritten, rerr = h.rewriteObjectStorageClass(ctx, in.Bucket, in.Name, *in.StorageClass)
			if rerr != nil {
				return ObjectMetadata{}, rerr
			}
		} else {
			rewritten = true
		}
		if !rewritten {
			metaMap[metaStorageClass] = *in.StorageClass
		}
	} else if scAux := rawMeta[metaStorageClass]; scAux != "" {
		metaMap[metaStorageClass] = scAux
	}
	var patched gcsObjectJSON
	if in.IfMetagenerationMatch != nil {
		patched, err = h.patchObjectMetadata(ctx, in.Bucket, in.Name, cur.ContentType, metaMap, rawMeta, *in.IfMetagenerationMatch)
	} else {
		patched, err = h.patchObjectMetadata(ctx, in.Bucket, in.Name, cur.ContentType, metaMap, rawMeta)
	}
	if err != nil {
		return ObjectMetadata{}, err
	}
	if pm, perr := strconv.ParseInt(patched.Metageneration, 10, 64); perr == nil && pm > cur.Metageneration {
		cur.Metageneration = pm
	}
	return cur, nil
}

func (h *HTTPEmulatorBackend) listObjectsPage(
	ctx context.Context,
	bucket, prefix, delimiter, pageToken string,
	maxResults int,
	includeVersions bool,
) ([]gcsObjectJSON, []string, string, error) {
	q := url.Values{}
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if delimiter != "" {
		q.Set("delimiter", delimiter)
	}
	if maxResults > 0 {
		q.Set("maxResults", strconv.Itoa(maxResults))
	}
	if pageToken != "" {
		q.Set("pageToken", pageToken)
	}
	if includeVersions {
		q.Set("versions", "true")
	}
	u := fmt.Sprintf("%s/storage/v1/b/%s/o?%s", h.baseURL, url.PathEscape(bucket), q.Encode())
	resp, err := h.doReq(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return nil, nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil, "", ErrBucketNotFound
	}
	if resp.StatusCode == http.StatusForbidden {
		return nil, nil, "", accessDeniedErr(resp.Body)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, nil, "", ErrTooManyRequests
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, nil, "", fmt.Errorf("gcsstore: list objects: status %d", resp.StatusCode)
	}
	var payload struct {
		Items         []gcsObjectJSON `json:"items"`
		Prefixes      []string        `json:"prefixes"`
		NextPageToken string          `json:"nextPageToken"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, nil, "", err
	}
	return payload.Items, payload.Prefixes, payload.NextPageToken, nil
}

func (h *HTTPEmulatorBackend) ListObjects(ctx context.Context, in ListObjectsInput) (ListObjectsOutput, error) {
	ctx, cancel := withControlTimeout(ctx)
	defer cancel()
	if _, err := h.HeadBucket(ctx, in.Bucket); err != nil {
		return ListObjectsOutput{}, err
	}
	maxKeys := in.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	// Fetch all matching items without maxResults/delimiter because fake-gcs-server
	// truncates responses when maxResults is set without emitting nextPageToken.
	var allEntries []ObjectMetadata
	tok := ""
	for {
		items, _, nextTok, err := h.listObjectsPage(ctx, in.Bucket, in.Prefix, "", tok, 0, in.IncludeVersions)
		if err != nil {
			return ListObjectsOutput{}, err
		}
		for _, it := range items {
			if !in.IncludeStaging && strings.HasPrefix(it.Name, StagingPrefix) {
				continue
			}
			allEntries = append(allEntries, decodeGCSObjectJSON(in.Bucket, it.Name, it))
		}
		if nextTok == "" || nextTok == tok {
			break
		}
		tok = nextTok
	}

	sort.Slice(allEntries, func(i, j int) bool {
		if allEntries[i].Name != allEntries[j].Name {
			return allEntries[i].Name < allEntries[j].Name
		}
		return allEntries[i].Generation > allEntries[j].Generation
	})

	type listItem struct {
		isPrefix bool
		prefix   string
		obj      ObjectMetadata
	}
	var merged []listItem
	seenPrefixes := map[string]bool{}
	for _, entry := range allEntries {
		if in.Delimiter != "" {
			rest := strings.TrimPrefix(entry.Name, in.Prefix)
			if idx := strings.Index(rest, in.Delimiter); idx >= 0 {
				cp := in.Prefix + rest[:idx+len(in.Delimiter)]
				if !seenPrefixes[cp] {
					seenPrefixes[cp] = true
					merged = append(merged, listItem{isPrefix: true, prefix: cp})
				}
				continue
			}
		}
		merged = append(merged, listItem{obj: entry})
	}

	sort.SliceStable(merged, func(i, j int) bool {
		ki := merged[i].prefix
		if !merged[i].isPrefix {
			ki = merged[i].obj.Name
		}
		kj := merged[j].prefix
		if !merged[j].isPrefix {
			kj = merged[j].obj.Name
		}
		return ki < kj
	})

	startIdx := 0
	cursor := in.ContinuationToken
	if cursor == "" {
		cursor = in.StartAfter
	}
	if cursor != "" {
		for i, item := range merged {
			key := item.prefix
			if !item.isPrefix {
				key = item.obj.Name
			}
			if key > cursor {
				startIdx = i
				break
			}
			startIdx = len(merged)
		}
	}

	endIdx := startIdx + maxKeys
	isTruncated := false
	nextToken := ""
	if endIdx < len(merged) {
		isTruncated = true
		last := merged[endIdx-1]
		if last.isPrefix {
			nextToken = last.prefix
		} else {
			nextToken = last.obj.Name
		}
	} else {
		endIdx = len(merged)
	}

	var out ListObjectsOutput
	out.IsTruncated = isTruncated
	out.NextToken = nextToken
	for _, item := range merged[startIdx:endIdx] {
		if item.isPrefix {
			out.CommonPrefixes = append(out.CommonPrefixes, item.prefix)
		} else {
			out.Objects = append(out.Objects, item.obj)
		}
	}
	return out, nil
}

func encodeAuxMetadata(
	userMeta, tags map[string]string,
	sums Checksums,
	etagOverride string,
	ret *ObjectRetention,
	legalHold bool,
	ce, cd, cl, cc string,
	metagen int64,
	s3StorageClass string,
) map[string]string {
	out := make(map[string]string)
	for k, v := range userMeta {
		out[k] = v
	}
	for k, v := range tags {
		out[metaTagPrefix+k] = v
	}
	if sums.MD5Base64 != "" {
		out[metaChkMD5] = sums.MD5Base64
	}
	if sums.CRC32Base64 != "" {
		out[metaChkCRC32] = sums.CRC32Base64
	}
	if sums.CRC32CBase64 != "" {
		out[metaChkCRC32C] = sums.CRC32CBase64
	}
	if sums.CRC64NVMEBase64 != "" {
		out[metaChkCRC64NVME] = sums.CRC64NVMEBase64
	}
	if sums.CRC64AzureLEBase64 != "" {
		out[metaChkCRC64Azure] = sums.CRC64AzureLEBase64
	}
	if sums.SHA1Base64 != "" {
		out[metaChkSHA1] = sums.SHA1Base64
	}
	if sums.SHA256Base64 != "" {
		out[metaChkSHA256] = sums.SHA256Base64
	}
	if etagOverride != "" {
		out[metaETagOverride] = etagOverride
	}
	if ret != nil {
		out[metaRetMode] = string(ret.Mode)
		out[metaRetUntil] = ret.RetainUntil.UTC().Format(time.RFC3339Nano)
	}
	if legalHold {
		out[metaLegalHold] = "true"
	}
	if ce != "" {
		out[metaContentEnc] = ce
	}
	if cd != "" {
		out[metaContentDisp] = cd
	}
	if cl != "" {
		out[metaContentLang] = cl
	}
	if cc != "" {
		out[metaCacheControl] = cc
	}
	if metagen > 1 {
		out[metaMetageneration] = strconv.FormatInt(metagen, 10)
	}
	if s3StorageClass != "" {
		out[metaS3StorageClass] = s3StorageClass
	}
	return out
}

func decodeGCSObjectJSON(bucket, name string, g gcsObjectJSON) ObjectMetadata {
	size, _ := strconv.ParseInt(g.Size, 10, 64)
	gen, _ := strconv.ParseInt(g.Generation, 10, 64)
	mgen, _ := strconv.ParseInt(g.Metageneration, 10, 64)
	if mgen == 0 {
		mgen = 1
	}
	userMeta := map[string]string{}
	tags := map[string]string{}
	sums := Checksums{
		MD5Base64:    g.Md5Hash,
		CRC32CBase64: g.Crc32c,
	}
	var ret *ObjectRetention
	var retMode RetentionMode
	var retUntil time.Time
	legalHold := false
	etagOverride := ""
	var ce, cd, cl, cc, auxSC, s3SC string
	for k, v := range g.Metadata {
		switch {
		case strings.HasPrefix(k, metaTagPrefix):
			tags[strings.TrimPrefix(k, metaTagPrefix)] = v
		case k == metaChkMD5:
			sums.MD5Base64 = v
		case k == metaChkCRC32:
			sums.CRC32Base64 = v
		case k == metaChkCRC32C:
			sums.CRC32CBase64 = v
		case k == metaChkCRC64NVME:
			sums.CRC64NVMEBase64 = v
		case k == metaChkCRC64Azure:
			sums.CRC64AzureLEBase64 = v
		case k == metaChkSHA1:
			sums.SHA1Base64 = v
		case k == metaChkSHA256:
			sums.SHA256Base64 = v
		case k == metaETagOverride:
			etagOverride = v
		case k == metaRetMode:
			retMode = RetentionMode(v)
		case k == metaRetUntil:
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
				retUntil = t
			}
		case k == metaLegalHold:
			legalHold = (v == "true")
		case k == metaContentEnc:
			ce = v
		case k == metaContentDisp:
			cd = v
		case k == metaContentLang:
			cl = v
		case k == metaCacheControl:
			cc = v
		case k == metaMetageneration:
			if bm, perr := strconv.ParseInt(v, 10, 64); perr == nil && bm > mgen {
				mgen = bm
			}
		case k == metaStorageClass:
			auxSC = v
		case k == metaS3StorageClass:
			s3SC = v
		case strings.HasPrefix(k, "_bridge_"):
			// ignore internal keys
		default:
			userMeta[k] = v
		}
	}
	if retMode != "" && !retUntil.IsZero() {
		ret = &ObjectRetention{Mode: retMode, RetainUntil: retUntil}
	}
	etag := g.Etag
	if etagOverride != "" {
		etag = ensureQuotedETag(etagOverride)
	} else if sums.MD5Base64 != "" {
		if raw, err := decodeB64(sums.MD5Base64); err == nil {
			sums.MD5Hex = fmt.Sprintf("%x", raw)
			etag = `"` + sums.MD5Hex + `"`
		}
	}
	if etag == "" {
		etag = `"` + strconv.FormatInt(gen, 10) + `"`
	}
	created := time.Now().UTC()
	if t, err := time.Parse(time.RFC3339Nano, g.TimeCreated); err == nil {
		created = t
	}
	updated := created
	if t, err := time.Parse(time.RFC3339Nano, g.Updated); err == nil {
		updated = t
	}
	sc := g.StorageClass
	if auxSC != "" {
		sc = auxSC
	}
	if sc == "" {
		sc = "STANDARD"
	}
	ct := g.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	return ObjectMetadata{
		Bucket:             bucket,
		Name:               name,
		VersionID:          g.Generation,
		Generation:         gen,
		Metageneration:     mgen,
		Size:               size,
		ContentType:        ct,
		ContentEncoding:    ce,
		ContentDisposition: cd,
		ContentLanguage:    cl,
		CacheControl:       cc,
		ETag:               etag,
		StorageClass:       sc,
		S3StorageClass:     s3SC,
		Metadata:           userMeta,
		Tags:               tags,
		Checksums:          sums,
		Created:            created,
		Updated:            updated,
		Retention:          ret,
		LegalHold:          legalHold,
		IsLatest:           true,
	}
}

func fromGCSObjectJSON(
	bucket, name string,
	g gcsObjectJSON,
	size int64,
	sums Checksums,
	etagOverride string,
	userMeta, tags map[string]string,
	ret *ObjectRetention,
	legalHold bool,
	in PutObjectInput,
) ObjectMetadata {
	gen, _ := strconv.ParseInt(g.Generation, 10, 64)
	mgen, _ := strconv.ParseInt(g.Metageneration, 10, 64)
	if mgen == 0 {
		mgen = 1
	}
	etag := `"` + sums.MD5Hex + `"`
	if etagOverride != "" {
		etag = ensureQuotedETag(etagOverride)
	}
	created := time.Now().UTC()
	if t, err := time.Parse(time.RFC3339Nano, g.TimeCreated); err == nil {
		created = t
	}
	sc := in.StorageClass
	if sc == "" {
		sc = g.StorageClass
	}
	if sc == "" {
		sc = "STANDARD"
	}
	ct := in.ContentType
	if ct == "" {
		ct = g.ContentType
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	return ObjectMetadata{
		Bucket:             bucket,
		Name:               name,
		VersionID:          g.Generation,
		Generation:         gen,
		Metageneration:     mgen,
		Size:               size,
		ContentType:        ct,
		ContentEncoding:    in.ContentEncoding,
		ContentDisposition: in.ContentDisposition,
		ContentLanguage:    in.ContentLanguage,
		CacheControl:       in.CacheControl,
		ETag:               etag,
		StorageClass:       sc,
		S3StorageClass:     in.S3StorageClass,
		Metadata:           maps.Clone(userMeta),
		Tags:               maps.Clone(tags),
		Checksums:          sums,
		Created:            created,
		Updated:            created,
		Retention:          cloneRetention(ret),
		LegalHold:          legalHold,
		IsLatest:           true,
	}
}

func decodeB64(s string) ([]byte, error) {
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawStdEncoding.DecodeString(s)
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
