package azblob

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	streamBufSize       = 64 * 1024
	maxBlockOrPageBytes = 4 * 1024 * 1024
	MaxRangeCRC64Bytes  = int64(4 << 20) // Azure Blob Get Blob x-ms-range-get-content-crc64 4 MiB cap
)

// ValidateRangeCRC64Length verifies that a range requested with
// x-ms-range-get-content-crc64=true is positive and within Azure's 4 MiB cap.
func ValidateRangeCRC64Length(length int64) error {
	if length <= 0 || length > MaxRangeCRC64Bytes {
		return fmt.Errorf("x-ms-range-get-content-crc64 requires a range length in [1, %d], got %d", MaxRangeCRC64Bytes, length)
	}
	return nil
}

var crc64Table = crc64.MakeTable(protocol.CRC64NVMEPoly)

// HandlerOptions configures the Azure Blob Storage REST handler.
type HandlerOptions struct {
	Store            gcsstore.Backend
	AccountName      string
	UDKDeriver       auth.UDKKeyDeriver
	JWKSVerifier     *auth.JWKSVerifier
	FaultChecker     *bridgeboot.FaultChecker
	Metrics          *telemetry.Metrics
	Semantics        *semantics.Evaluator
	PageBlobMode      bool
	AllowedCopyHosts  []string
	TrustedProxyCIDRs []netip.Prefix
	Clock             func() time.Time
}

// Handler implements Azure Blob Storage REST v2024-11-04..2026-10-06 over gcsstore.Backend.
type Handler struct {
	store             gcsstore.Backend
	accountName       string
	udkDeriver        auth.UDKKeyDeriver
	jwksVerifier      *auth.JWKSVerifier
	faultChecker      *bridgeboot.FaultChecker
	metrics           *telemetry.Metrics
	semantics         *semantics.Evaluator
	pageBlobMode      bool
	allowedCopyHosts  map[string]bool
	trustedProxyCIDRs []netip.Prefix
	state             *stateStore
	clock             func() time.Time
}

// NewHandler constructs an Azure Blob Storage REST Handler.
func NewHandler(opts HandlerOptions) *Handler {
	acct := strings.TrimSpace(opts.AccountName)
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	allowed := map[string]bool{
		"127.0.0.1": true,
		"localhost": true,
	}
	for _, h := range opts.AllowedCopyHosts {
		if h = strings.TrimSpace(strings.ToLower(h)); h != "" {
			allowed[h] = true
		}
	}
	return &Handler{
		store:            opts.Store,
		accountName:      acct,
		udkDeriver:       opts.UDKDeriver,
		jwksVerifier:     opts.JWKSVerifier,
		faultChecker:     opts.FaultChecker,
		metrics:          opts.Metrics,
		semantics:        opts.Semantics,
		pageBlobMode:      opts.PageBlobMode,
		allowedCopyHosts:  allowed,
		trustedProxyCIDRs: opts.TrustedProxyCIDRs,
		state:             newStateStore(clock),
		clock:            clock,
	}
}

// PageBlobModeFromEnv reads ENABLE_PAGEBLOB_PROFILE (or BRIDGE_ENABLE_PAGEBLOB_PROFILE), defaulting to false.
func PageBlobModeFromEnv() bool {
	for _, key := range []string{"ENABLE_PAGEBLOB_PROFILE", "BRIDGE_ENABLE_PAGEBLOB_PROFILE"} {
		if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
			if v, err := strconv.ParseBool(raw); err == nil {
				return v
			}
		}
	}
	return false
}

// OperationClassifier maps an Azure Blob REST request to a cpguard.EvalRequest.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	q := r.URL.Query()
	restype := strings.ToLower(q.Get("restype"))
	comp := strings.ToLower(q.Get("comp"))
	_, cont, blob, isSvc := h.parseBlobPath(r)
	_ = cls

	if isSvc || restype == "service" || restype == "account" {
		if comp == "userdelegationkey" {
			return cpguard.EvalRequest{
				Operation: "GetUserDelegationKey",
				Class:     cpguard.ClassData,
				Resource:  "account",
			}, true
		}
		if restype == "account" && comp == "properties" {
			return cpguard.EvalRequest{
				Operation: "GetAccountInfo",
				Class:     cpguard.ClassControlRead,
				Resource:  "account",
			}, true
		}
		return cpguard.EvalRequest{
			Operation: "ListContainers",
			Class:     cpguard.ClassControlRead,
			Resource:  "account",
		}, true
	}

	if restype == "container" {
		op := "ContainerOp"
		opClass := cpguard.ClassControlRead
		var checker cpguard.ExistenceChecker
		switch r.Method {
		case http.MethodPut:
			switch comp {
			case "lease":
				op = "LeaseContainer"
				opClass = cpguard.ClassData
			case "metadata":
				op = "SetContainerMetadata"
				opClass = cpguard.ClassControlWrite
				checker = h.bucketExistsChecker
			default:
				op = "CreateContainer"
				opClass = cpguard.ClassControlWrite
				checker = h.bucketExistsChecker
			}
		case http.MethodDelete:
			op = "DeleteContainer"
			opClass = cpguard.ClassControlDestructive
		case http.MethodGet, http.MethodHead:
			if comp == "list" {
				op = "ListBlobs"
				opClass = cpguard.ClassData
			} else {
				op = "GetContainerProperties"
				opClass = cpguard.ClassControlRead
			}
		}
		return cpguard.EvalRequest{
			Operation: op,
			Class:     opClass,
			Resource:  cont,
			Checker:   checker,
		}, true
	}

	res := cont
	if blob != "" {
		res = cont + "/" + blob
	}
	return cpguard.EvalRequest{
		Operation: r.Method + "_" + comp,
		Class:     cpguard.ClassData,
		Resource:  res,
	}, true
}

func (h *Handler) bucketExistsChecker(ctx context.Context, resource string) (bool, error) {
	_, err := h.store.HeadBucket(ctx, resource)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, gcsstore.ErrBucketNotFound) {
		return false, nil
	}
	return false, err
}

// ExtractAuditTarget extracts target metadata for Layer 4 audit records.
func ExtractAuditTarget(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "storage.googleapis.com"}
	}
	_, cont, blob, _ := parseBlobRequestPath(r, defaultAzureAccountFromEnv())
	res := cont
	gcpRes := "//storage.googleapis.com/projects/_/buckets/" + cont
	if blob != "" {
		res = cont + "/" + blob
		gcpRes += "/objects/" + blob
	}
	return audit.TargetInfo{
		Resource:    res,
		RawKey:      blob,
		GCPService:  "storage.googleapis.com",
		GCPResource: gcpRes,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Check fault injection (mockgcp /_debug/faults) on every data/control request.
	if h.faultChecker != nil {
		if err := h.faultChecker.Check(ctx, "storage", "gcs"); err != nil {
			switch status.Code(err) {
			case codes.ResourceExhausted:
				w.Header().Set("Retry-After", "2")
				h.writeXMLErrOrigin(w, r, http.StatusServiceUnavailable, "ServerBusy", "Storage backend temporarily busy; please retry.", errmap.OriginGCPQuota)
			case codes.Unavailable, codes.Aborted:
				w.Header().Set("Retry-After", "2")
				h.writeXMLErrOrigin(w, r, http.StatusServiceUnavailable, "ServerBusy", "Storage backend temporarily busy; please retry.", errmap.OriginGCPBackend)
			case codes.PermissionDenied:
				h.writeXMLErrOrigin(w, r, http.StatusForbidden, "AuthorizationFailure", "Access denied by upstream storage policy.", errmap.OriginGCPIAM)
			case codes.DeadlineExceeded:
				h.writeXMLErrOrigin(w, r, http.StatusGatewayTimeout, "OperationTimedOut", "Storage operation timed out.", errmap.OriginGCPBackend)
			default:
				h.writeXMLErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "Upstream storage failure.", errmap.OriginGCPBackend)
			}
			return
		}
	}

	q := r.URL.Query()
	acct, cont, blob, isSvc := h.parseBlobPath(r)
	if acct == "" {
		acct = h.accountName
	}

	// Enforce explicit Authorization: Bearer JWT validation in ALL auth modes
	// (including WORKLOAD_PASSTHROUGH) so forged/bare/tab Bearer headers ALWAYS fail closed.
	if err := h.verifyExplicitBearerToken(ctx, r); err != nil {
		h.writeXMLErrOrigin(w, r, http.StatusUnauthorized, "AuthenticationFailed", "Invalid or unauthorized Bearer token.", errmap.OriginBridgeAuth)
		return
	}

	restype := strings.ToLower(q.Get("restype"))
	comp := strings.ToLower(q.Get("comp"))

	// Enforce User-Delegation SAS even in WORKLOAD_PASSTHROUGH when ?sig=&skoid= are supplied,
	// and enforce SAS permissions for Account/Service SAS authenticated in VERIFIED_HMAC_MAPPING.
	if auth.IsUserDelegationSASRequest(r) {
		sasAcct := acct
		if restype == "account" && h.accountName != "" {
			sasAcct = h.accountName
		}
		sasP, err := auth.VerifyUserDelegationSASWithTrustedProxies(ctx, r, sasAcct, h.udkDeriver, h.clock, h.trustedProxyCIDRs)
		if err != nil {
			h.writeXMLErrOrigin(w, r, http.StatusForbidden, "AuthenticationFailed", err.Error(), errmap.OriginBridgeAuth)
			return
		}
		if !h.sasAllowsOp(ctx, sasP.Permissions, r.Method, restype, comp, cont, blob) {
			h.writeXMLErrOrigin(w, r, http.StatusForbidden, "AuthorizationPermissionMismatch", "This request is not authorized to perform this operation using this permission.", errmap.OriginBridgeAuth)
			return
		}
	} else if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil && (p.AuthMethod == auth.AuthMethodAzureSAS || p.AuthMethod == auth.AuthMethodAzureUserDelegationSAS || p.SASPermissions != "") {
		if !h.sasAllowsOp(ctx, p.SASPermissions, r.Method, restype, comp, cont, blob) {
			h.writeXMLErrOrigin(w, r, http.StatusForbidden, "AuthorizationPermissionMismatch", "This request is not authorized to perform this operation using this permission.", errmap.OriginBridgeAuth)
			return
		}
	}

	if isSvc || restype == "service" || restype == "account" {
		if restype == "account" {
			if (r.Method == http.MethodGet || r.Method == http.MethodHead) && comp == "properties" {
				h.handleGetAccountInfo(w, r)
				return
			}
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidQueryParameterValue", "Unsupported account operation.")
			return
		}
		if r.Method == http.MethodPost && comp == "userdelegationkey" {
			auth.HandleUserDelegationKey(w, r, h.udkDeriver, h.clock)
			return
		}
		if r.Method == http.MethodGet && comp == "list" {
			h.handleListContainers(w, r, acct)
			return
		}
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidQueryParameterValue", "Unsupported service operation.")
		return
	}

	if cont == "" {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidUri", "Container name is required.")
		return
	}

	if restype == "container" || (blob == "" && (comp == "list" || comp == "metadata" || comp == "lease")) {
		h.handleContainer(w, r, acct, cont, comp, q)
		return
	}

	if blob == "" {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidUri", "Blob name is required.")
		return
	}

	h.handleBlob(w, r, acct, cont, blob, comp, q)
}

func (h *Handler) verifyExplicitBearerToken(ctx context.Context, r *http.Request) error {
	if r == nil {
		return nil
	}
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return err
	}
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil && p.AuthMethod == auth.AuthMethodAzureBearerJWT {
		return nil
	}
	rawTok, isBearer := auth.ParseBearerToken(authHdr)
	if !isBearer {
		return nil
	}
	if rawTok == "" || h.jwksVerifier == nil {
		return auth.ErrInvalidIdentityToken
	}
	claims, err := h.jwksVerifier.Verify(ctx, rawTok)
	if err != nil {
		return auth.ErrInvalidIdentityToken
	}
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
		if sub := claims.PrimarySubject(); sub != "" {
			p.FederatedSubject = sub
			p.ObjectID = claims.ObjectID
			p.TenantID = claims.TenantID
			p.ActorVerified = true
			p.ActorClaims = claims
		}
	}
	return nil
}

func (h *Handler) handleGetAccountInfo(w http.ResponseWriter, r *http.Request) {
	h.setCommon(w, r, "", time.Time{})
	w.Header().Set("x-ms-account-kind", "StorageV2")
	w.Header().Set("x-ms-sku-name", "Standard_LRS")
	w.Header().Set("x-ms-is-hns-enabled", "false")
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleListContainers(w http.ResponseWriter, r *http.Request, acct string) {
	buckets, err := h.store.ListBuckets(r.Context())
	if err != nil {
		h.writeStoreErr(w, r, "", err)
		return
	}
	q := r.URL.Query()
	prefix := q.Get("prefix")
	var items []containerItemXML
	for _, b := range buckets {
		if prefix != "" && !strings.HasPrefix(b.Name, prefix) {
			continue
		}
		ls, lst := h.state.leaseHeaders(r.Context(), h.store, b.Name, "")
		items = append(items, containerItemXML{
			Name: b.Name,
			Properties: containerPropertiesXML{
				LastModified: b.Created.UTC().Format(http.TimeFormat),
				ETag:         protocol.FormatAzureETag(b.Created.UnixNano()),
				LeaseStatus:  ls,
				LeaseState:   lst,
			},
		})
	}
	res := enumerationResultsContainers{
		ServiceEndpoint: fmt.Sprintf("http://%s/%s", r.Host, acct),
		Prefix:          prefix,
		Containers:      containersXML{Container: items},
	}
	h.writeXMLOK(w, r, http.StatusOK, res, "")
}

func (h *Handler) handleContainer(w http.ResponseWriter, r *http.Request, acct, cont, comp string, q url.Values) {
	ctx := r.Context()
	leaseID := strings.TrimSpace(r.Header.Get("x-ms-lease-id"))

	if comp == "lease" && r.Method == http.MethodPut {
		if _, err := h.store.HeadBucket(ctx, cont); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		h.handleLeaseHTTP(w, r, cont, "")
		return
	}

	switch r.Method {
	case http.MethodPut:
		if comp == "metadata" {
			info, err := h.store.HeadBucket(ctx, cont)
			if err != nil {
				h.writeStoreErr(w, r, cont, err)
				return
			}
			if err := h.state.checkLease(ctx, h.store, cont, "", leaseID, false); err != nil {
				h.writeLeaseErr(w, r, true, err)
				return
			}
			meta := extractAzureMetadata(r.Header)
			if err := h.store.SetBucketTags(ctx, cont, meta); err != nil {
				h.writeStoreErr(w, r, cont, err)
				return
			}
			h.setCommon(w, r, protocol.FormatAzureETag(info.Created.UnixNano()), info.Created)
			w.WriteHeader(http.StatusOK)
			return
		}
		info, err := h.store.CreateBucket(ctx, cont, false)
		if err != nil {
			if errors.Is(err, gcsstore.ErrBucketAlreadyExists) {
				h.writeXMLErr(w, r, http.StatusConflict, "ContainerAlreadyExists", "The specified container already exists.")
				return
			}
			h.writeStoreErr(w, r, cont, err)
			return
		}
		if meta := extractAzureMetadata(r.Header); len(meta) > 0 {
			_ = h.store.SetBucketTags(ctx, cont, meta)
		}
		h.setCommon(w, r, protocol.FormatAzureETag(info.Created.UnixNano()), info.Created)
		w.WriteHeader(http.StatusCreated)

	case http.MethodDelete:
		if _, err := h.store.HeadBucket(ctx, cont); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		if err := h.state.checkLease(ctx, h.store, cont, "", leaseID, true); err != nil {
			h.writeLeaseErr(w, r, true, err)
			return
		}
		// Delete objects inside container if non-empty before removing container bucket.
		listed, err := h.store.ListObjects(ctx, gcsstore.ListObjectsInput{Bucket: cont, IncludeVersions: true})
		if err == nil {
			for _, obj := range listed.Objects {
				_, _ = h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
					Bucket:     cont,
					Name:       obj.Name,
					VersionID:  obj.VersionID,
					HardDelete: true,
				})
				h.state.clearBlobState(ctx, h.store, cont, obj.Name)
			}
		}
		if err := h.store.DeleteBucket(ctx, cont); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		h.setCommon(w, r, "", time.Time{})
		w.WriteHeader(http.StatusAccepted)

	case http.MethodGet, http.MethodHead:
		if comp == "list" {
			h.handleListBlobs(w, r, acct, cont, q)
			return
		}
		info, err := h.store.HeadBucket(ctx, cont)
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		if comp == "metadata" {
			tags, _ := h.store.GetBucketTags(ctx, cont)
			for k, v := range tags {
				w.Header().Set("X-Ms-Meta-"+k, v)
			}
		}
		ls, lst := h.state.leaseHeaders(ctx, h.store, cont, "")
		w.Header().Set("X-Ms-Lease-Status", ls)
		w.Header().Set("X-Ms-Lease-State", lst)
		h.setCommon(w, r, protocol.FormatAzureETag(info.Created.UnixNano()), info.Created)
		w.WriteHeader(http.StatusOK)

	default:
		h.writeXMLErr(w, r, http.StatusMethodNotAllowed, "UnsupportedHttpVerb", "Unsupported HTTP method for container.")
	}
}

func (h *Handler) handleListBlobs(w http.ResponseWriter, r *http.Request, acct, cont string, q url.Values) {
	maxResults := 5000
	if raw := q.Get("maxresults"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidQueryParameterValue", "maxresults must be a positive integer")
			return
		}
		maxResults = n
	}
	incRaw := strings.ToLower(q.Get("include"))
	incMeta := strings.Contains(incRaw, "metadata")
	incTags := strings.Contains(incRaw, "tags")

	out, err := h.store.ListObjects(r.Context(), gcsstore.ListObjectsInput{
		Bucket:            cont,
		Prefix:            q.Get("prefix"),
		Delimiter:         q.Get("delimiter"),
		ContinuationToken: q.Get("marker"),
		MaxKeys:           maxResults,
		IncludeStaging:    false,
	})
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}

	blobLeases := h.state.listBlobLeaseHeaders(r.Context(), h.store, cont)
	var blobs []blobItemXML
	for _, obj := range out.Objects {
		kind := blobKindFromMeta(obj.Metadata)
		ls, lst := "unlocked", "available"
		if pair, ok := blobLeases[obj.Name]; ok {
			ls, lst = pair[0], pair[1]
		}
		size := obj.Size
		etag := azureObjectETag(obj)
		if kind == blobKindPage {
			if pst, ok := h.state.getPageState(r.Context(), h.store, cont, obj.Name); ok {
				size = pst.Size
				etag = pst.ETag
			}
		}
		item := blobItemXML{
			Name: obj.Name,
			Properties: blobPropertiesXML{
				CreationTime:    obj.Created.UTC().Format(http.TimeFormat),
				LastModified:    obj.Updated.UTC().Format(http.TimeFormat),
				ETag:            etag,
				ContentLength:   size,
				ContentType:     obj.ContentType,
				ContentMD5:      obj.Checksums.MD5Base64,
				BlobType:        string(kind),
				AccessTier:      gcsStorageClassToAzureTier(obj.StorageClass),
				LeaseStatus:     ls,
				LeaseState:      lst,
				ServerEncrypted: true,
			},
		}
		if incMeta && len(obj.Metadata) > 0 {
			userMeta := stripInternalMeta(obj.Metadata)
			if len(userMeta) > 0 {
				var entries []xmlEntry
				keys := make([]string, 0, len(userMeta))
				for k := range userMeta {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				for _, k := range keys {
					entries = append(entries, xmlEntry{Key: k, Value: userMeta[k]})
				}
				item.Metadata = &rawMetadataXML{Entries: entries}
			}
		}
		if incTags && len(obj.Tags) > 0 {
			var txs []tagXML
			for k, v := range obj.Tags {
				txs = append(txs, tagXML{Key: k, Value: v})
			}
			sort.Slice(txs, func(i, j int) bool { return txs[i].Key < txs[j].Key })
			item.Tags = &taggingXML{TagSet: tagSetXML{Tag: txs}}
		}
		blobs = append(blobs, item)
	}
	var prefixes []blobPrefixXML
	for _, p := range out.CommonPrefixes {
		prefixes = append(prefixes, blobPrefixXML{Name: p})
	}
	res := enumerationResultsBlobs{
		ServiceEndpoint: fmt.Sprintf("http://%s/%s", r.Host, acct),
		ContainerName:   cont,
		Prefix:          q.Get("prefix"),
		Marker:          q.Get("marker"),
		Delimiter:       q.Get("delimiter"),
		Blobs: blobsXML{
			Blob:       blobs,
			BlobPrefix: prefixes,
		},
		NextMarker: out.NextToken,
	}
	h.writeXMLOK(w, r, http.StatusOK, res, "")
}

func (h *Handler) handleBlob(w http.ResponseWriter, r *http.Request, acct, cont, blob, comp string, q url.Values) {
	ctx := r.Context()
	leaseID := strings.TrimSpace(r.Header.Get("x-ms-lease-id"))

	if comp == "lease" && r.Method == http.MethodPut {
		if _, err := h.store.HeadObject(ctx, cont, blob, ""); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		h.handleLeaseHTTP(w, r, cont, blob)
		return
	}

	switch comp {
	case "block":
		h.handlePutBlock(w, r, cont, blob, q)
		return
	case "blocklist":
		if r.Method == http.MethodPut {
			h.handlePutBlockList(w, r, cont, blob, leaseID)
		} else {
			h.handleGetBlockList(w, r, cont, blob, q)
		}
		return
	case "appendblock":
		h.handleAppendBlock(w, r, cont, blob, leaseID)
		return
	case "page":
		h.handlePutPage(w, r, cont, blob, leaseID)
		return
	case "pagelist":
		h.handleGetPageRanges(w, r, cont, blob)
		return
	case "tier":
		h.handleSetBlobTier(w, r, cont, blob, leaseID)
		return
	case "metadata":
		h.handleBlobMetadata(w, r, cont, blob, leaseID)
		return
	case "tags":
		h.handleBlobTags(w, r, cont, blob)
		return
	case "properties":
		h.handleSetBlobProperties(w, r, cont, blob, leaseID)
		return
	case "snapshot":
		h.handleCreateSnapshot(w, r, cont, blob, leaseID)
		return
	}

	switch r.Method {
	case http.MethodPut:
		if copySrc := strings.TrimSpace(r.Header.Get("x-ms-copy-source")); copySrc != "" {
			h.handleCopyBlob(w, r, acct, cont, blob, copySrc, leaseID)
			return
		}
		h.handlePutBlob(w, r, cont, blob, leaseID)
	case http.MethodGet, http.MethodHead:
		h.handleGetOrHeadBlob(w, r, cont, blob, q, leaseID)
	case http.MethodDelete:
		h.handleDeleteBlob(w, r, cont, blob, q, leaseID)
	default:
		h.writeXMLErr(w, r, http.StatusMethodNotAllowed, "UnsupportedHttpVerb", "Unsupported HTTP method for blob.")
	}
}

func (h *Handler) handleLeaseHTTP(w http.ResponseWriter, r *http.Request, cont, blob string) {
	action := strings.ToLower(strings.TrimSpace(r.Header.Get("x-ms-lease-action")))
	proposed := strings.TrimSpace(r.Header.Get("x-ms-lease-proposed-id"))
	provided := strings.TrimSpace(r.Header.Get("x-ms-lease-id"))

	duration := 30
	if raw := strings.TrimSpace(r.Header.Get("x-ms-lease-duration")); raw != "" {
		d, err := strconv.Atoi(raw)
		if err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Invalid x-ms-lease-duration")
			return
		}
		duration = d
	}
	breakPeriod := 0
	if raw := strings.TrimSpace(r.Header.Get("x-ms-lease-break-period")); raw != "" {
		bp, err := strconv.Atoi(raw)
		if err != nil || bp < 0 || bp > 60 {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Invalid x-ms-lease-break-period")
			return
		}
		breakPeriod = bp
	}

	res, err := h.state.handleLeaseOp(r.Context(), h.store, cont, blob, action, proposed, provided, duration, breakPeriod)
	if err != nil {
		switch {
		case errors.Is(err, errLeaseAlreadyLocked):
			h.writeXMLErr(w, r, http.StatusConflict, "LeaseAlreadyPresent", "There is already a lease present.")
		case errors.Is(err, errLeaseNotPresent):
			h.writeXMLErr(w, r, http.StatusConflict, "LeaseNotPresentWithLeaseOperation", "There is currently no lease on the resource.")
		case errors.Is(err, errLeaseBroken):
			h.writeXMLErr(w, r, http.StatusConflict, "LeaseAlreadyBroken", "The lease has already been broken.")
		case errors.Is(err, errLeaseMismatch):
			h.writeXMLErr(w, r, http.StatusPreconditionFailed, "LeaseIdMismatchWithLeaseOperation", "The lease ID specified did not match the lease ID.")
		default:
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", err.Error())
		}
		return
	}
	if res.LeaseID != "" {
		w.Header().Set("X-Ms-Lease-Id", res.LeaseID)
	}
	if action == "break" {
		w.Header().Set("X-Ms-Lease-Time", strconv.Itoa(res.LeaseTime))
	}
	h.setCommon(w, r, protocol.FormatAzureETag(h.clock().UnixNano()), h.clock().UTC())
	w.WriteHeader(res.Status)
}

func (h *Handler) handlePutBlob(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if _, err := h.store.HeadBucket(ctx, cont); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}

	blobType := strings.TrimSpace(r.Header.Get("x-ms-blob-type"))
	if blobType == "" {
		blobType = string(blobKindBlock)
	}
	ct := strings.TrimSpace(r.Header.Get("x-ms-blob-content-type"))
	if ct == "" {
		ct = strings.TrimSpace(r.Header.Get("Content-Type"))
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	meta := extractAzureMetadata(r.Header)
	tags := parseAzureTagsHeader(r.Header.Get("x-ms-tags"))

	ifNoneMatchZero := strings.TrimSpace(r.Header.Get("If-None-Match")) == "*"

	switch blobKind(blobType) {
	case blobKindPage:
		if !h.pageBlobMode {
			msg := "PageBlob operations are disabled on standard GCS profile; set enable_pageblob_profile = true (ENABLE_PAGEBLOB_PROFILE=true)"
			err := h.semantics.Check(ctx, semantics.GuardAzBlobPageBlobUnsupported, "PutBlob", msg, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "InvalidBlobType",
				HTTPStatus: http.StatusBadRequest,
				Message:    msg,
			})
			h.writeDomainXMLErr(w, r, errmap.FromError(err))
			return
		}
		rawLen := strings.TrimSpace(r.Header.Get("x-ms-blob-content-length"))
		size, err := strconv.ParseInt(rawLen, 10, 64)
		if err != nil || size < 0 || size%512 != 0 {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "PageBlob x-ms-blob-content-length must be a non-negative multiple of 512.")
			return
		}
		seq := int64(0)
		if rawSeq := strings.TrimSpace(r.Header.Get("x-ms-blob-sequence-number")); rawSeq != "" {
			if parsed, serr := strconv.ParseInt(rawSeq, 10, 64); serr == nil {
				seq = parsed
			}
		}
		// Enforce Azure conditional headers (supporting both 0x-hex Azure ETag and MD5 ETag) before PutObject.
		if condErr := h.checkAzureWriteConditions(ctx, cont, blob, r); condErr != nil {
			h.writeStoreErr(w, r, cont, condErr)
			return
		}
		// Seed placeholder metadata in store so container listing & delete work cleanly.
		objMeta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:                cont,
			Name:                  blob,
			Body:                  bytes.NewReader(nil),
			ContentType:           ct,
			Metadata:              withBlobMeta(meta, blobKindPage),
			Tags:                  tags,
			IfGenerationMatchZero: ifNoneMatchZero,
			BypassPrecondition:    true,
		})
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		pst, perr := h.state.initPageBlob(ctx, h.store, cont, blob, size, seq, ct, meta, tags)
		if perr != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", perr.Error())
			return
		}
		w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
		h.setCommon(w, r, pst.ETag, objMeta.Updated)
		w.WriteHeader(http.StatusCreated)

	case blobKindAppend:
		if condErr := h.checkAzureWriteConditions(ctx, cont, blob, r); condErr != nil {
			h.writeStoreErr(w, r, cont, condErr)
			return
		}
		objMeta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:                cont,
			Name:                  blob,
			Body:                  bytes.NewReader(nil),
			ContentType:           ct,
			Metadata:              withBlobMeta(meta, blobKindAppend, metaBridgeCommittedBlocks, "0"),
			Tags:                  tags,
			IfGenerationMatchZero: ifNoneMatchZero,
			BypassPrecondition:    true,
		})
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
		h.setCommon(w, r, azureObjectETag(objMeta), objMeta.Updated)
		w.WriteHeader(http.StatusCreated)

	case blobKindBlock:
		sc := "STANDARD"
		if rawTier := r.Header.Get("x-ms-access-tier"); rawTier != "" {
			mapped, ok := azureTierToGCSStorageClass(rawTier)
			if !ok {
				h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Unsupported access tier.")
				return
			}
			sc = mapped
		}
		expCRC64 := strings.TrimSpace(r.Header.Get("x-ms-content-crc64"))
		expMD5 := strings.TrimSpace(r.Header.Get("x-ms-blob-content-md5"))
		if expMD5 == "" {
			expMD5 = strings.TrimSpace(r.Header.Get("Content-MD5"))
		}
		// Enforce Azure conditional headers (supporting both 0x-hex Azure ETag and MD5 ETag) before PutObject.
		if condErr := h.checkAzureWriteConditions(ctx, cont, blob, r); condErr != nil {
			h.writeStoreErr(w, r, cont, condErr)
			return
		}
		objMeta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:                cont,
			Name:                  blob,
			Body:                  r.Body,
			ContentType:           ct,
			ContentEncoding:       r.Header.Get("x-ms-blob-content-encoding"),
			ContentDisposition:    r.Header.Get("x-ms-blob-content-disposition"),
			ContentLanguage:       r.Header.Get("x-ms-blob-content-language"),
			CacheControl:          r.Header.Get("x-ms-blob-cache-control"),
			StorageClass:          sc,
			Metadata:              withBlobMeta(meta, blobKindBlock),
			Tags:                  tags,
			IfGenerationMatchZero: ifNoneMatchZero,
			BypassPrecondition:    true,
			ExpectedMD5Base64:     expMD5,
			ExpectedCRC64Azure:    expCRC64,
		})
		if err != nil {
			if errors.Is(err, gcsstore.ErrBadDigest) {
				code := "Md5Mismatch"
				if strings.Contains(err.Error(), "crc64") {
					code = "Crc64Mismatch"
				}
				h.writeXMLErr(w, r, http.StatusBadRequest, code, "The checksum specified in the request did not match the computed value.")
				return
			}
			h.writeStoreErr(w, r, cont, err)
			return
		}
		w.Header().Set("Content-MD5", objMeta.Checksums.MD5Base64)
		w.Header().Set("X-Ms-Content-Crc64", objMeta.Checksums.CRC64AzureLEBase64)
		w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
		h.setCommon(w, r, azureObjectETag(objMeta), objMeta.Updated)
		w.WriteHeader(http.StatusCreated)

	default:
		h.writeXMLErr(w, r, http.StatusConflict, "InvalidBlobType", "Unsupported x-ms-blob-type.")
	}
}

func (h *Handler) handlePutBlock(w http.ResponseWriter, r *http.Request, cont, blob string, q url.Values) {
	ctx := r.Context()
	if _, err := h.store.HeadBucket(ctx, cont); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	blockID := q.Get("blockid")
	if blockID == "" {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidBlockId", "Missing blockid query parameter.")
		return
	}
	if _, err := base64.StdEncoding.DecodeString(blockID); err != nil {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidBlockId", "blockid must be valid Base64.")
		return
	}

	stagingName := uncommittedBlockObjName(blob, blockID)
	expCRC64 := strings.TrimSpace(r.Header.Get("x-ms-content-crc64"))
	expMD5 := strings.TrimSpace(r.Header.Get("Content-MD5"))

	meta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:             cont,
		Name:               stagingName,
		Body:               r.Body,
		Metadata:           map[string]string{metaBridgeBlockID: blockID},
		ExpectedMD5Base64:  expMD5,
		ExpectedCRC64Azure: expCRC64,
	})
	if err != nil {
		if errors.Is(err, gcsstore.ErrBadDigest) {
			code := "Md5Mismatch"
			if strings.Contains(err.Error(), "crc64") {
				code = "Crc64Mismatch"
			}
			h.writeXMLErr(w, r, http.StatusBadRequest, code, err.Error())
			return
		}
		h.writeStoreErr(w, r, cont, err)
		return
	}
	w.Header().Set("X-Ms-Content-Crc64", meta.Checksums.CRC64AzureLEBase64)
	w.Header().Set("Content-MD5", meta.Checksums.MD5Base64)
	w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
	h.setCommon(w, r, "", meta.Updated)
	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) handlePutBlockList(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if _, err := h.store.HeadBucket(ctx, cont); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	if condErr := h.checkAzureWriteConditions(ctx, cont, blob, r); condErr != nil {
		h.writeStoreErr(w, r, cont, condErr)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
	if err != nil {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Failed to read BlockList XML.")
		return
	}
	var bl blockListXML
	if err := xml.Unmarshal(body, &bl); err != nil {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Malformed BlockList XML.")
		return
	}
	resolved, prevUncomm, err := h.state.resolveBlockList(ctx, h.store, cont, blob, bl.Items)
	if err != nil {
		code := "InvalidBlockList"
		if errors.Is(err, errInvalidBlockID) {
			code = "InvalidBlockId"
		}
		h.writeXMLErr(w, r, http.StatusBadRequest, code, err.Error())
		return
	}
	azMeta := extractAzureMetadata(r.Header)
	azTags := parseAzureTagsHeader(r.Header.Get("x-ms-tags"))
	if len(resolved) == 0 {
		ct := firstStr(r.Header.Get("x-ms-blob-content-type"), "application/octet-stream")
		meta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:                cont,
			Name:                  blob,
			Body:                  bytes.NewReader(nil),
			ContentType:           ct,
			ContentEncoding:       r.Header.Get("x-ms-blob-content-encoding"),
			ContentDisposition:    r.Header.Get("x-ms-blob-content-disposition"),
			ContentLanguage:       r.Header.Get("x-ms-blob-content-language"),
			CacheControl:          r.Header.Get("x-ms-blob-cache-control"),
			Metadata:              withBlobMeta(azMeta, blobKindBlock),
			Tags:                  azTags,
			IfGenerationMatchZero: strings.TrimSpace(r.Header.Get("If-None-Match")) == "*",
			BypassPrecondition:    true,
		})
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		if cerr := h.state.commitBlocks(ctx, h.store, cont, blob, nil, prevUncomm); cerr != nil {
			h.writeStoreErr(w, r, cont, cerr)
			return
		}
		w.Header().Set("X-Ms-Content-Crc64", meta.Checksums.CRC64AzureLEBase64)
		w.Header().Set("Content-MD5", meta.Checksums.MD5Base64)
		w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
		h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
		w.WriteHeader(http.StatusCreated)
		return
	}

	sources := make([]gcsstore.ComposeSource, len(resolved))
	for i, blk := range resolved {
		sources[i] = gcsstore.ComposeSource{Bucket: cont, Name: blk.StagingName}
	}
	ct := firstStr(r.Header.Get("x-ms-blob-content-type"), "application/octet-stream")
	meta, err := gcsstore.ComposeTree(ctx, h.store, gcsstore.ComposeInput{
		Bucket:                cont,
		DestName:              blob,
		Sources:               sources,
		ContentType:           ct,
		ContentEncoding:       r.Header.Get("x-ms-blob-content-encoding"),
		ContentDisposition:    r.Header.Get("x-ms-blob-content-disposition"),
		ContentLanguage:       r.Header.Get("x-ms-blob-content-language"),
		CacheControl:          r.Header.Get("x-ms-blob-cache-control"),
		Metadata:              withBlobMeta(azMeta, blobKindBlock),
		Tags:                  azTags,
		IfGenerationMatchZero: strings.TrimSpace(r.Header.Get("If-None-Match")) == "*",
	})
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if cerr := h.state.commitBlocks(ctx, h.store, cont, blob, resolved, prevUncomm); cerr != nil {
		h.writeStoreErr(w, r, cont, cerr)
		return
	}
	// Keep committed blocks available ONLY if future BlockList references <Committed>, or drop uncommitted staging cleanup safely.
	w.Header().Set("X-Ms-Content-Crc64", meta.Checksums.CRC64AzureLEBase64)
	w.Header().Set("Content-MD5", meta.Checksums.MD5Base64)
	w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) handleGetBlockList(w http.ResponseWriter, r *http.Request, cont, blob string, q url.Values) {
	if _, err := h.store.HeadBucket(r.Context(), cont); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	listType := strings.ToLower(q.Get("blocklisttype"))
	if listType == "" {
		listType = "committed"
	}
	comm, uncomm, err := h.state.getBlockLists(r.Context(), h.store, cont, blob)
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	var resp blockListResponseXML
	if listType == "committed" || listType == "all" {
		for _, b := range comm {
			resp.CommittedBlocks.Block = append(resp.CommittedBlocks.Block, blockEntryXML{Name: b.ID, Size: b.Size})
		}
	}
	if listType == "uncommitted" || listType == "all" {
		for _, b := range uncomm {
			resp.UncommittedBlocks.Block = append(resp.UncommittedBlocks.Block, blockEntryXML{Name: b.ID, Size: b.Size})
		}
	}
	h.writeXMLOK(w, r, http.StatusOK, resp, "")
}

func (h *Handler) handleAppendBlock(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	appendPos, hasPos, err := parseOptionalInt64Header(r.Header.Get("x-ms-blob-condition-appendpos"))
	if err != nil || (hasPos && appendPos < 0) {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Invalid x-ms-blob-condition-appendpos.")
		return
	}
	maxSize, hasMax, err := parseOptionalInt64Header(r.Header.Get("x-ms-blob-condition-maxsize"))
	if err != nil || (hasMax && maxSize < 0) {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Invalid x-ms-blob-condition-maxsize.")
		return
	}

	data, err := io.ReadAll(io.LimitReader(r.Body, maxBlockOrPageBytes+1))
	if err != nil {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidInput", err.Error())
		return
	}
	if len(data) > maxBlockOrPageBytes {
		h.writeXMLErr(w, r, http.StatusRequestEntityTooLarge, "RequestBodyTooLarge", "The request body is too large and exceeds the maximum permissible limit.")
		return
	}
	if expMD5 := strings.TrimSpace(r.Header.Get("Content-MD5")); expMD5 != "" {
		sum := md5.Sum(data)
		if base64.StdEncoding.EncodeToString(sum[:]) != expMD5 {
			h.writeXMLErr(w, r, http.StatusBadRequest, "Md5Mismatch", "AppendBlock Content-MD5 mismatch.")
			return
		}
	}
	if expCRC := strings.TrimSpace(r.Header.Get("x-ms-content-crc64")); expCRC != "" {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], crc64.Checksum(data, crc64Table))
		if base64.StdEncoding.EncodeToString(b[:]) != expCRC {
			h.writeXMLErr(w, r, http.StatusBadRequest, "Crc64Mismatch", "AppendBlock CRC64 mismatch.")
			return
		}
	}

	offset, count, meta, err := h.state.appendBlock(ctx, h.store, cont, blob, data, hasPos, appendPos, hasMax, maxSize)
	if err != nil {
		switch {
		case errors.Is(err, errInvalidBlobType):
			h.writeXMLErr(w, r, http.StatusConflict, "InvalidBlobType", "The blob type is invalid for this operation.")
		case errors.Is(err, errAppendPosMismatch):
			h.writeXMLErr(w, r, http.StatusPreconditionFailed, "AppendPositionConditionNotMet", "The append position condition specified was not met.")
		case errors.Is(err, errAppendMaxExceeded):
			h.writeXMLErr(w, r, http.StatusPreconditionFailed, "MaxBlobSizeConditionNotMet", "The max blob size condition specified was not met.")
		default:
			h.writeStoreErr(w, r, cont, err)
		}
		return
	}
	w.Header().Set("X-Ms-Blob-Append-Offset", strconv.FormatInt(offset, 10))
	w.Header().Set("X-Ms-Blob-Committed-Block-Count", strconv.Itoa(count))
	w.Header().Set("X-Ms-Content-Crc64", meta.Checksums.CRC64AzureLEBase64)
	w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) handlePutPage(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if !h.pageBlobMode {
		msg := "PageBlob operations are disabled on standard GCS profile; set enable_pageblob_profile = true (ENABLE_PAGEBLOB_PROFILE=true)"
		err := h.semantics.Check(ctx, semantics.GuardAzBlobPageBlobUnsupported, "PutPage", msg, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "InvalidBlobType",
			HTTPStatus: http.StatusBadRequest,
			Message:    msg,
		})
		h.writeDomainXMLErr(w, r, errmap.FromError(err))
		return
	}
	if _, err := h.store.HeadObject(ctx, cont, blob, ""); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if h.state.getBlobKind(ctx, h.store, cont, blob) != blobKindPage {
		h.writeXMLErr(w, r, http.StatusConflict, "InvalidBlobType", "The blob type is invalid for this operation.")
		return
	}
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	writeMode := strings.ToLower(strings.TrimSpace(r.Header.Get("x-ms-page-write")))
	if writeMode != "update" && writeMode != "clear" {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "x-ms-page-write must be update or clear.")
		return
	}
	rngHdr := firstStr(r.Header.Get("x-ms-range"), r.Header.Get("Range"))
	start, end, ok := parseAzureByteRange(rngHdr)
	if !ok || end < start || start%512 != 0 || (end+1)%512 != 0 {
		msg := "The page range specified is invalid or not 512-byte aligned."
		err := h.semantics.Check(ctx, semantics.GuardAzBlobPageBlobUnsupported, "PutPage", msg, &errmap.DomainError{
			Kind:       errmap.KindInvalidRange,
			Code:       "InvalidPageRange",
			HTTPStatus: http.StatusBadRequest,
			Message:    msg,
		})
		h.writeDomainXMLErr(w, r, errmap.FromError(err))
		return
	}
	var data []byte
	if writeMode == "update" {
		var err error
		data, err = io.ReadAll(io.LimitReader(r.Body, maxBlockOrPageBytes+1))
		if err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidInput", err.Error())
			return
		}
		if len(data) > maxBlockOrPageBytes {
			h.writeXMLErr(w, r, http.StatusRequestEntityTooLarge, "RequestBodyTooLarge", "The request body is too large and exceeds the maximum permissible limit.")
			return
		}
	}
	pst, err := h.state.putPage(ctx, h.store, cont, blob, start, end, writeMode == "clear", data)
	if err != nil {
		if errors.Is(err, errInvalidPageRange) {
			semErr := h.semantics.Check(ctx, semantics.GuardAzBlobPageBlobUnsupported, "PutPage", err.Error(), &errmap.DomainError{
				Kind:       errmap.KindInvalidRange,
				Code:       "InvalidPageRange",
				HTTPStatus: http.StatusBadRequest,
				Message:    err.Error(),
			})
			h.writeDomainXMLErr(w, r, errmap.FromError(semErr))
			return
		}
		h.writeStoreErr(w, r, cont, err)
		return
	}
	w.Header().Set("X-Ms-Blob-Sequence-Number", strconv.FormatInt(pst.SeqNum, 10))
	w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
	h.setCommon(w, r, pst.ETag, pst.Updated)
	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) handleGetPageRanges(w http.ResponseWriter, r *http.Request, cont, blob string) {
	if _, err := h.store.HeadObject(r.Context(), cont, blob, ""); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	pst, ok := h.state.getPageState(r.Context(), h.store, cont, blob)
	if !ok {
		h.writeXMLErr(w, r, http.StatusConflict, "InvalidBlobType", "Not a PageBlob.")
		return
	}
	var resp pageListXML
	for _, pr := range pst.Ranges {
		resp.PageRanges = append(resp.PageRanges, pageRangeXML{Start: pr.Start, End: pr.End})
	}
	w.Header().Set("X-Ms-Blob-Content-Length", strconv.FormatInt(pst.Size, 10))
	h.writeXMLOK(w, r, http.StatusOK, resp, pst.ETag)
}

func (h *Handler) handleGetOrHeadBlob(w http.ResponseWriter, r *http.Request, cont, blob string, q url.Values, leaseID string) {
	ctx := r.Context()
	snapTS := q.Get("snapshot")
	targetName := blob
	if snapTS != "" {
		sn, ok := h.state.getSnapshot(ctx, h.store, cont, blob, snapTS)
		if !ok {
			h.writeXMLErr(w, r, http.StatusNotFound, "BlobNotFound", "Snapshot not found.")
			return
		}
		targetName = sn.Staging
	}

	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, false); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}

	kind := h.state.getBlobKind(ctx, h.store, cont, blob)
	if kind == blobKindAppend {
		// AppendBlock flushes directly to GCS; no process-local pending buffer exists.
	}

	rngHdr := firstStr(r.Header.Get("x-ms-range"), r.Header.Get("Range"))
	var hasRange bool
	var rStart, rEnd int64
	if rngHdr != "" {
		var ok bool
		rStart, rEnd, ok = parseAzureByteRange(rngHdr)
		if !ok {
			h.writeXMLErr(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "Invalid Range header.")
			return
		}
		hasRange = true
	}

	if kind == blobKindPage && snapTS == "" {
		pst, ok := h.state.getPageState(r.Context(), h.store, cont, blob)
		if !ok {
			h.writeXMLErr(w, r, http.StatusNotFound, "BlobNotFound", "Blob not found.")
			return
		}
		start := int64(0)
		length := pst.Size
		status := http.StatusOK
		if hasRange {
			if rStart >= pst.Size {
				h.writeXMLErr(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "Requested range out of bounds.")
				return
			}
			end := rEnd
			if end < 0 || end >= pst.Size {
				end = pst.Size - 1
			}
			start = rStart
			length = end - rStart + 1
			status = http.StatusPartialContent
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, pst.Size))
		}
		ls, lst := h.state.leaseHeaders(ctx, h.store, cont, blob)
		w.Header().Set("Content-Type", pst.ContentType)
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("X-Ms-Blob-Type", string(blobKindPage))
		w.Header().Set("X-Ms-Blob-Sequence-Number", strconv.FormatInt(pst.SeqNum, 10))
		w.Header().Set("X-Ms-Lease-Status", ls)
		w.Header().Set("X-Ms-Lease-State", lst)
		w.Header().Set("X-Ms-Server-Encrypted", "true")
		for k, v := range stripInternalMeta(pst.Metadata) {
			w.Header().Set("X-Ms-Meta-"+k, v)
		}
		h.setCommon(w, r, pst.ETag, pst.Updated)
		if r.Method == http.MethodHead {
			w.WriteHeader(status)
			return
		}
		rc, serr := h.state.streamPageRange(ctx, h.store, cont, pst, start, length)
		if serr != nil {
			h.writeStoreErr(w, r, cont, serr)
			return
		}
		defer rc.Close()
		w.WriteHeader(status)
		buf := make([]byte, streamBufSize)
		_, _ = io.CopyBuffer(w, rc, buf)
		return
	}

	if r.Method == http.MethodHead && !hasRange {
		meta, err := h.store.HeadObject(ctx, cont, targetName, "")
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		if err := checkAzureETagCond(meta, r); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		h.stampBlobGetHeaders(w, cont, blob, kind, meta, false, 0, 0, meta.Size)
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
		w.WriteHeader(http.StatusOK)
		return
	}

	if headMeta, herr := h.store.HeadObject(ctx, cont, targetName, ""); herr != nil {
		h.writeStoreErr(w, r, cont, herr)
		return
	} else if cErr := checkAzureETagCond(headMeta, r); cErr != nil {
		h.writeStoreErr(w, r, cont, cErr)
		return
	}

	got, err := h.store.GetObject(ctx, gcsstore.GetObjectInput{
		Bucket:     cont,
		Name:       targetName,
		HasRange:   hasRange,
		RangeStart: rStart,
		RangeEnd:   rEnd,
	})
	if err != nil {
		if errors.Is(err, gcsstore.ErrNotModified) {
			h.setCommon(w, r, "", time.Time{})
			w.WriteHeader(http.StatusNotModified)
			return
		}
		h.writeStoreErr(w, r, cont, err)
		return
	}
	defer got.Body.Close()

	// Optionally compute range CRC64/MD5 if range header requested it without breaking streaming.
	bodyBytes := got.Body
	var rangeCRC64 string
	var rangeLen = got.Metadata.Size
	if got.PartialRange {
		rangeLen = got.RangeEnd - got.RangeStart + 1
		if strings.EqualFold(r.Header.Get("x-ms-range-get-content-crc64"), "true") {
			if verr := ValidateRangeCRC64Length(rangeLen); verr != nil {
				h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", verr.Error())
				return
			}
			raw, rerr := io.ReadAll(io.LimitReader(got.Body, MaxRangeCRC64Bytes+1))
			if rerr != nil {
				h.writeStoreErr(w, r, cont, rerr)
				return
			}
			if int64(len(raw)) > MaxRangeCRC64Bytes {
				h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", fmt.Sprintf("Range body exceeds maximum %d bytes for x-ms-range-get-content-crc64.", MaxRangeCRC64Bytes))
				return
			}
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], crc64.Checksum(raw, crc64Table))
			rangeCRC64 = base64.StdEncoding.EncodeToString(b[:])
			rangeLen = int64(len(raw))
			bodyBytes = io.NopCloser(bytes.NewReader(raw))
		}
	}

	h.stampBlobGetHeaders(w, cont, blob, kind, got.Metadata, got.PartialRange, got.RangeStart, got.RangeEnd, got.TotalSize)
	if rangeCRC64 != "" {
		w.Header().Set("X-Ms-Content-Crc64", rangeCRC64)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(rangeLen, 10))
	h.setCommon(w, r, azureObjectETag(got.Metadata), got.Metadata.Updated)
	status := http.StatusOK
	if got.PartialRange {
		status = http.StatusPartialContent
	}
	w.WriteHeader(status)
	if r.Method == http.MethodHead {
		return
	}
	buf := make([]byte, streamBufSize)
	_, _ = io.CopyBuffer(w, bodyBytes, buf)
}

func (h *Handler) stampBlobGetHeaders(w http.ResponseWriter, cont, blob string, kind blobKind, meta gcsstore.ObjectMetadata, partial bool, rStart, rEnd, totalSize int64) {
	ls, lst := h.state.leaseHeaders(context.Background(), h.store, cont, blob)
	w.Header().Set("Content-Type", meta.ContentType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("X-Ms-Blob-Type", string(kind))
	w.Header().Set("X-Ms-Creation-Time", meta.Created.UTC().Format(http.TimeFormat))
	w.Header().Set("X-Ms-Lease-Status", ls)
	w.Header().Set("X-Ms-Lease-State", lst)
	w.Header().Set("X-Ms-Server-Encrypted", "true")
	w.Header().Set("X-Ms-Access-Tier", gcsStorageClassToAzureTier(meta.StorageClass))
	if meta.StorageClass == "" || meta.StorageClass == "STANDARD" {
		w.Header().Set("X-Ms-Access-Tier-Inferred", "true")
	}
	if meta.Checksums.MD5Base64 != "" {
		w.Header().Set("X-Ms-Blob-Content-Md5", meta.Checksums.MD5Base64)
		if !partial {
			w.Header().Set("Content-MD5", meta.Checksums.MD5Base64)
		}
	}
	if meta.Checksums.CRC64AzureLEBase64 != "" {
		w.Header().Set("X-Ms-Content-Crc64", meta.Checksums.CRC64AzureLEBase64)
	}
	if kind == blobKindAppend {
		w.Header().Set("X-Ms-Blob-Committed-Block-Count", strconv.Itoa(committedBlockCountFromMeta(meta.Metadata)))
	}
	if meta.ContentEncoding != "" {
		w.Header().Set("Content-Encoding", meta.ContentEncoding)
	}
	if meta.ContentDisposition != "" {
		w.Header().Set("Content-Disposition", meta.ContentDisposition)
	}
	if meta.ContentLanguage != "" {
		w.Header().Set("Content-Language", meta.ContentLanguage)
	}
	if meta.CacheControl != "" {
		w.Header().Set("Cache-Control", meta.CacheControl)
	}
	if len(meta.Tags) > 0 {
		w.Header().Set("X-Ms-Tag-Count", strconv.Itoa(len(meta.Tags)))
	}
	for k, v := range stripInternalMeta(meta.Metadata) {
		w.Header().Set("X-Ms-Meta-"+k, v)
	}
	if partial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rStart, rEnd, totalSize))
	}
}

func (h *Handler) handleDeleteBlob(w http.ResponseWriter, r *http.Request, cont, blob string, q url.Values, leaseID string) {
	ctx := r.Context()
	if snap := q.Get("snapshot"); snap != "" {
		sn, ok := h.state.getSnapshot(ctx, h.store, cont, blob, snap)
		if !ok {
			h.writeXMLErr(w, r, http.StatusNotFound, "BlobNotFound", "Snapshot not found.")
			return
		}
		_, _ = h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: cont, Name: sn.Staging, HardDelete: true})
		h.setCommon(w, r, "", time.Time{})
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if _, err := h.store.HeadObject(ctx, cont, blob, ""); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	if _, err := h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: cont, Name: blob, HardDelete: true}); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	h.state.clearBlobState(ctx, h.store, cont, blob)
	h.setCommon(w, r, "", time.Time{})
	w.WriteHeader(http.StatusAccepted)
}

func (h *Handler) handleCopyBlob(w http.ResponseWriter, r *http.Request, acct, dstCont, dstBlob, rawSrc, leaseID string) {
	ctx := r.Context()
	if _, err := h.store.HeadBucket(ctx, dstCont); err != nil {
		h.writeStoreErr(w, r, dstCont, err)
		return
	}
	if err := h.state.checkLease(ctx, h.store, dstCont, dstBlob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}

	var srcCont, srcBlob string
	if strings.HasPrefix(rawSrc, "http://") || strings.HasPrefix(rawSrc, "https://") {
		if err := ValidateCopySourceURL(rawSrc, h.allowedCopyHosts); err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", err.Error())
			return
		}
		u, err := url.Parse(rawSrc)
		if err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Malformed x-ms-copy-source.")
			return
		}
		_, srcCont, srcBlob, _ = parseBlobPathForHost(u.Path, u.Host, u.Query(), h.copySourceAccount(u.Host))
	} else {
		srcPath := rawSrc
		var srcQ url.Values
		if u, err := url.Parse(rawSrc); err == nil {
			srcPath = u.Path
			srcQ = u.Query()
		}
		_, srcCont, srcBlob, _ = parseBlobPathForHost(srcPath, "", srcQ, h.accountName)
		if srcCont == "" {
			srcCont = dstCont
			srcBlob = strings.TrimPrefix(srcPath, "/")
		}
	}
	if srcCont == "" || srcBlob == "" {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Malformed x-ms-copy-source.")
		return
	}

	meta, err := h.store.CopyObject(ctx, gcsstore.CopyObjectInput{
		SrcBucket: srcCont,
		SrcName:   srcBlob,
		DstBucket: dstCont,
		DstName:   dstBlob,
	})
	if err != nil {
		h.writeStoreErr(w, r, srcCont, err)
		return
	}
	copiedMeta := maps.Clone(meta.Metadata)
	if copiedMeta == nil {
		copiedMeta = map[string]string{}
	}
	copiedMeta[metaBridgeBlobType] = string(blobKindBlock)
	delete(copiedMeta, metaBridgeCommittedBlocks)
	if updated, uerr := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
		Bucket:                 dstCont,
		Name:                   dstBlob,
		ReplaceMetadata:        true,
		Metadata:               copiedMeta,
		SkipMetagenerationBump: true,
	}); uerr == nil {
		meta = updated
	}
	w.Header().Set("X-Ms-Copy-Id", fmt.Sprintf("copy-%d", meta.Generation))
	w.Header().Set("X-Ms-Copy-Status", "success")
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusAccepted)
	_ = acct
}

func (h *Handler) handleSetBlobTier(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	tier := strings.TrimSpace(r.Header.Get("x-ms-access-tier"))
	sc, ok := azureTierToGCSStorageClass(tier)
	if !ok {
		h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "Unsupported access tier.")
		return
	}
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	if err := h.checkAzureWriteConditions(ctx, cont, blob, r); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	if _, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
		Bucket:                 cont,
		Name:                   blob,
		StorageClass:           &sc,
		SkipMetagenerationBump: true,
	}); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	h.setCommon(w, r, "", time.Time{})
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleBlobMetadata(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if r.Method == http.MethodPut {
		if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, true); err != nil {
			h.writeLeaseErr(w, r, false, err)
			return
		}
		if err := h.checkAzureWriteConditions(ctx, cont, blob, r); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		cur, err := h.store.HeadObject(ctx, cont, blob, "")
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		merged := maps.Clone(cur.Metadata)
		if merged == nil {
			merged = map[string]string{}
		}
		for k := range parseAzMetaKeys(cur.Metadata) {
			delete(merged, k)
		}
		newAzMeta := extractAzureMetadata(r.Header)
		for k, v := range newAzMeta {
			if !isInternalBridgeMetaKey(k) {
				merged[k] = v
			}
		}
		azKeys := make([]string, 0, len(newAzMeta))
		for k := range newAzMeta {
			if !isInternalBridgeMetaKey(k) {
				azKeys = append(azKeys, k)
			}
		}
		sort.Strings(azKeys)
		if len(azKeys) > 0 {
			if rawKeys, jerr := json.Marshal(azKeys); jerr == nil {
				merged[metaBridgeAzMetaKeys] = string(rawKeys)
			}
		} else {
			delete(merged, metaBridgeAzMetaKeys)
		}
		if merged[metaBridgeBlobType] == "" {
			merged[metaBridgeBlobType] = string(blobKindBlock)
		}
		meta, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
			Bucket:          cont,
			Name:            blob,
			ReplaceMetadata: true,
			Metadata:        merged,
		})
		if err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
		h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
		w.WriteHeader(http.StatusOK)
		return
	}
	meta, err := h.store.HeadObject(ctx, cont, blob, "")
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	for k, v := range stripInternalMeta(meta.Metadata) {
		w.Header().Set("X-Ms-Meta-"+k, v)
	}
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleBlobTags(w http.ResponseWriter, r *http.Request, cont, blob string) {
	ctx := r.Context()
	if r.Method == http.MethodPut {
		if err := h.checkAzureWriteConditions(ctx, cont, blob, r); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
		if err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Failed to read Tags XML.")
			return
		}
		var tx taggingXML
		if err := xml.Unmarshal(raw, &tx); err != nil {
			h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Malformed Tags XML.")
			return
		}
		tags := make(map[string]string, len(tx.TagSet.Tag))
		for _, t := range tx.TagSet.Tag {
			tags[t.Key] = t.Value
		}
		if _, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
			Bucket:                 cont,
			Name:                   blob,
			ReplaceTags:            true,
			Tags:                   tags,
			SkipMetagenerationBump: true,
		}); err != nil {
			h.writeStoreErr(w, r, cont, err)
			return
		}
		h.setCommon(w, r, "", time.Time{})
		w.WriteHeader(http.StatusNoContent)
		return
	}
	meta, err := h.store.HeadObject(ctx, cont, blob, "")
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	var tx taggingXML
	keys := make([]string, 0, len(meta.Tags))
	for k := range meta.Tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		tx.TagSet.Tag = append(tx.TagSet.Tag, tagXML{Key: k, Value: meta.Tags[k]})
	}
	h.writeXMLOK(w, r, http.StatusOK, tx, "")
}

func (h *Handler) handleSetBlobProperties(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	if err := h.state.checkLease(r.Context(), h.store, cont, blob, leaseID, true); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	if err := h.checkAzureWriteConditions(r.Context(), cont, blob, r); err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	in := gcsstore.UpdateObjectInput{Bucket: cont, Name: blob}
	if v := r.Header.Get("x-ms-blob-content-type"); v != "" {
		in.ContentType = &v
	}
	if v := r.Header.Get("x-ms-blob-content-encoding"); v != "" {
		in.ContentEncoding = &v
	}
	if v := r.Header.Get("x-ms-blob-content-disposition"); v != "" {
		in.ContentDisposition = &v
	}
	if v := r.Header.Get("x-ms-blob-content-language"); v != "" {
		in.ContentLanguage = &v
	}
	if v := r.Header.Get("x-ms-blob-cache-control"); v != "" {
		in.CacheControl = &v
	}
	meta, err := h.store.UpdateObject(r.Context(), in)
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleCreateSnapshot(w http.ResponseWriter, r *http.Request, cont, blob, leaseID string) {
	ctx := r.Context()
	if err := h.state.checkLease(ctx, h.store, cont, blob, leaseID, false); err != nil {
		h.writeLeaseErr(w, r, false, err)
		return
	}
	ts := h.clock().UTC().Format("2006-01-02T15:04:05.0000000Z")
	snapStaging := snapshotObjName(blob, ts)
	meta, err := h.store.CopyObject(ctx, gcsstore.CopyObjectInput{
		SrcBucket: cont,
		SrcName:   blob,
		DstBucket: cont,
		DstName:   snapStaging,
	})
	if err != nil {
		h.writeStoreErr(w, r, cont, err)
		return
	}
	w.Header().Set("X-Ms-Snapshot", ts)
	w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
	h.setCommon(w, r, azureObjectETag(meta), meta.Updated)
	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) setCommon(w http.ResponseWriter, r *http.Request, etag string, lastMod time.Time) {
	_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, protocol.AzureHeaderOptions{ETag: etag})
	if !lastMod.IsZero() {
		w.Header().Set("Last-Modified", lastMod.UTC().Format(http.TimeFormat))
	}
}

func (h *Handler) writeXMLOK(w http.ResponseWriter, r *http.Request, status int, payload any, etag string) {
	raw, err := xml.Marshal(payload)
	if err != nil {
		h.writeXMLErr(w, r, http.StatusInternalServerError, "InternalError", err.Error())
		return
	}
	full := append([]byte(xml.Header), raw...)
	h.setCommon(w, r, etag, time.Time{})
	w.Header().Set("Content-Type", protocol.ContentTypeAzureXML)
	w.Header().Set("Content-Length", strconv.Itoa(len(full)))
	w.WriteHeader(status)
	_, _ = w.Write(full)
}

func (h *Handler) writeDomainXMLErr(w http.ResponseWriter, r *http.Request, de *errmap.DomainError) {
	if de == nil {
		h.writeXMLErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "An internal error occurred.", errmap.OriginBridgeInternal)
		return
	}
	for k, v := range de.ExtraHeaders {
		w.Header().Set(k, v)
	}
	origin := errmap.OriginFromError(de, de.HTTPStatus)
	status := de.HTTPStatus
	if status == 0 {
		status = http.StatusBadRequest
	}
	code := de.Code
	if code == "" {
		code = "InvalidInput"
	}
	h.writeXMLErrOrigin(w, r, status, code, de.Message, origin)
}

func (h *Handler) writeXMLErr(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	origin := errmap.ErrorOrigin(w.Header().Get(errmap.HeaderBridgeErrorOrigin))
	if origin == "" {
		origin = errmap.StatusFallbackOrigin(status)
	}
	h.writeXMLErrOrigin(w, r, status, code, msg, origin)
}

func (h *Handler) writeXMLErrOrigin(w http.ResponseWriter, r *http.Request, status int, code, msg string, origin errmap.ErrorOrigin) {
	errmap.SetOriginHeader(w.Header(), origin)
	_ = protocol.WriteAzureXMLError(w, r, status, code, msg, protocol.AzureHeaderOptions{})
}

func (h *Handler) writeStoreErr(w http.ResponseWriter, r *http.Request, _ string, err error) {
	var method, path string
	if r != nil {
		method = r.Method
		if r.URL != nil {
			path = r.URL.Path
		}
	}
	switch {
	case errors.Is(err, gcsstore.ErrBucketNotFound):
		h.writeXMLErrOrigin(w, r, http.StatusNotFound, "ContainerNotFound", "The specified container does not exist.", errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrBucketAlreadyExists):
		h.writeXMLErrOrigin(w, r, http.StatusConflict, "ContainerAlreadyExists", "The specified container already exists.", errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrObjectNotFound):
		h.writeXMLErrOrigin(w, r, http.StatusNotFound, "BlobNotFound", "The specified blob does not exist.", errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrPreconditionFailed):
		h.writeXMLErrOrigin(w, r, http.StatusPreconditionFailed, "ConditionNotMet", "The condition specified using HTTP conditional header(s) is not met.", errmap.OriginBridgeValidation)
	case errors.Is(err, gcsstore.ErrNotModified):
		h.setCommon(w, r, "", time.Time{})
		w.WriteHeader(http.StatusNotModified)
	case errors.Is(err, gcsstore.ErrAccessDenied):
		slog.Warn("azblob: upstream storage access denied", "method", method, "path", path, "error", err)
		h.writeXMLErrOrigin(w, r, http.StatusForbidden, "AuthorizationFailure", "Access denied by upstream storage policy.", errmap.OriginGCPIAM)
	case errors.Is(err, gcsstore.ErrInvalidRange):
		h.writeXMLErrOrigin(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The range specified is invalid for the current size of the resource.", errmap.OriginBridgeValidation)
	case errors.Is(err, gcsstore.ErrTooManyRequests):
		w.Header().Set("Retry-After", "2")
		h.writeXMLErrOrigin(w, r, http.StatusServiceUnavailable, "ServerBusy", "Storage service busy; retry.", errmap.OriginGCPQuota)
	default:
		slog.Warn("azblob: internal storage error", "method", method, "path", path, "error", err)
		h.writeXMLErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "An internal storage error occurred.", errmap.OriginBridgeInternal)
	}
}

func (h *Handler) writeLeaseErr(w http.ResponseWriter, r *http.Request, isContainer bool, err error) {
	switch {
	case errors.Is(err, errLeaseRequired):
		h.writeXMLErrOrigin(w, r, http.StatusPreconditionFailed, "LeaseIdMissing", "There is currently a lease on the resource and no lease ID was specified in the request.", errmap.OriginBridgeValidation)
	case errors.Is(err, errLeaseMismatch):
		code := "LeaseIdMismatchWithBlobOperation"
		if isContainer {
			code = "LeaseIdMismatchWithContainerOperation"
		}
		h.writeXMLErrOrigin(w, r, http.StatusPreconditionFailed, code, "The lease ID specified did not match the lease ID.", errmap.OriginBridgeValidation)
	default:
		h.writeXMLErrOrigin(w, r, http.StatusConflict, "LeaseLost", err.Error(), errmap.OriginBridgeValidation)
	}
}

func defaultAzureAccountFromEnv() string {
	return strings.TrimSpace(os.Getenv("AZURE_STORAGE_ACCOUNT"))
}

func (h *Handler) parseBlobPath(r *http.Request) (acct, container, blob string, isService bool) {
	defaultAcct := ""
	if h != nil {
		defaultAcct = h.accountName
	}
	return parseBlobRequestPath(r, defaultAcct)
}

func (h *Handler) copySourceAccount(rawHost string) string {
	host := strings.ToLower(strings.TrimSpace(rawHost))
	if splitHost, _, err := net.SplitHostPort(host); err == nil {
		host = splitHost
	} else {
		host = strings.Trim(host, "[]")
	}
	if net.ParseIP(host) == nil && strings.Contains(host, ".blob.") {
		if prefix, _, ok := strings.Cut(host, "."); ok && prefix != "" {
			return prefix
		}
	}
	if h != nil && h.accountName != "" {
		return h.accountName
	}
	return defaultAzureAccountFromEnv()
}

func parseBlobRequestPath(r *http.Request, defaultAccount string) (acct, container, blob string, isService bool) {
	if r == nil || r.URL == nil {
		return strings.TrimSpace(defaultAccount), "", "", true
	}
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	return parseBlobPathForHost(r.URL.Path, host, r.URL.Query(), defaultAccount)
}

// parseBlobPathForHost aligns azblob's request path parsing with auth.extractAzureStoragePath:
// when defaultAccount (or the virtual host prefix if defaultAccount is empty) matches segs[0],
// the URL is parsed as path-style (/<account>/<container>/<blob...>); otherwise it is parsed
// as virtual-hosted (/<container>/<blob...>) so nested 3+ segment virtual-hosted blobs keep
// segs[0] as the container and segs[1:] as the blob key.
func parseBlobPathForHost(path, host string, q url.Values, defaultAccount string) (acct, container, blob string, isService bool) {
	acct = strings.TrimSpace(defaultAccount)
	h := strings.TrimSpace(host)
	if splitHost, _, err := net.SplitHostPort(h); err == nil {
		h = splitHost
	} else {
		h = strings.Trim(h, "[]")
	}
	if acct == "" && net.ParseIP(h) == nil && strings.Contains(strings.ToLower(h), ".blob.") {
		if prefix, _, ok := strings.Cut(h, "."); ok && prefix != "" {
			acct = prefix
		}
	}

	trimmed := strings.TrimSuffix(strings.TrimPrefix(path, "/"), "/")
	if trimmed == "" {
		return acct, "", "", true
	}
	segs := strings.Split(trimmed, "/")
	restype := ""
	if q != nil {
		restype = strings.ToLower(q.Get("restype"))
	}
	isSvcQuery := restype == "service" || restype == "account"

	if acct == "" || strings.EqualFold(segs[0], acct) {
		acct = segs[0]
		if len(segs) == 1 {
			return acct, "", "", true
		}
		if len(segs) == 2 {
			return acct, segs[1], "", isSvcQuery
		}
		return acct, segs[1], strings.Join(segs[2:], "/"), isSvcQuery
	}

	if len(segs) == 1 {
		return acct, segs[0], "", isSvcQuery
	}
	return acct, segs[0], strings.Join(segs[1:], "/"), isSvcQuery
}

func parseAzureByteRange(hdr string) (start, end int64, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if hdr == "" {
		return 0, 0, false
	}
	lower := strings.ToLower(hdr)
	if !strings.HasPrefix(lower, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(hdr[6:])
	left, right, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false
	}
	left = strings.TrimSpace(left)
	right = strings.TrimSpace(right)
	if left == "" {
		// suffix range
		n, err := strconv.ParseInt(right, 10, 64)
		if err != nil || n <= 0 {
			return 0, 0, false
		}
		return -n, -1, true
	}
	s, err := strconv.ParseInt(left, 10, 64)
	if err != nil || s < 0 {
		return 0, 0, false
	}
	if right == "" {
		return s, -1, true
	}
	e, err := strconv.ParseInt(right, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	return s, e, true
}

func extractAzureMetadata(hdr http.Header) map[string]string {
	out := map[string]string{}
	for k, vals := range hdr {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-ms-meta-") && len(vals) > 0 {
			name := lower[len("x-ms-meta-"):]
			if name != "" {
				out[name] = vals[0]
			}
		}
	}
	return out
}

func parseAzureTagsHeader(raw string) map[string]string {
	out := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return out
	}
	vals, err := url.ParseQuery(raw)
	if err != nil {
		return out
	}
	for k, vs := range vals {
		if len(vs) > 0 {
			out[k] = vs[0]
		}
	}
	return out
}

func (h *Handler) sasAllowsOp(ctx context.Context, perms, method, restype, comp, cont, blob string) bool {
	if perms == "" {
		return false
	}
	if comp == "acl" {
		return false
	}
	if method == http.MethodPost && comp == "userdelegationkey" {
		return false
	}
	if restype == "account" && comp == "properties" && (method == http.MethodGet || method == http.MethodHead) {
		return strings.ContainsAny(perms, "rl")
	}
	if comp == "list" {
		return method == http.MethodGet && strings.ContainsAny(perms, "l")
	}
	if comp == "tags" {
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodPut:
			return strings.ContainsAny(perms, "t")
		default:
			return false
		}
	}
	if comp == "appendblock" {
		return method == http.MethodPut && strings.ContainsAny(perms, "aw")
	}
	switch comp {
	case "metadata", "properties", "lease", "block", "blocklist", "page", "snapshot", "copy":
		switch method {
		case http.MethodGet, http.MethodHead:
			return strings.ContainsAny(perms, "r")
		case http.MethodPut, http.MethodPost:
			return strings.ContainsAny(perms, "w")
		default:
			return false
		}
	}
	if comp != "" {
		return false
	}
	if restype == "container" || blob == "" {
		switch method {
		case http.MethodGet, http.MethodHead:
			return strings.ContainsAny(perms, "r")
		case http.MethodPut:
			return strings.ContainsAny(perms, "cw")
		case http.MethodDelete:
			return strings.ContainsAny(perms, "d")
		default:
			return false
		}
	}
	switch method {
	case http.MethodGet, http.MethodHead:
		return strings.ContainsAny(perms, "r")
	case http.MethodDelete:
		return strings.ContainsAny(perms, "d")
	case http.MethodPut:
		if strings.ContainsAny(perms, "w") {
			return true
		}
		if strings.ContainsAny(perms, "c") {
			if h == nil || h.store == nil || cont == "" {
				return false
			}
			_, err := h.store.HeadObject(ctx, cont, blob, "")
			return errors.Is(err, gcsstore.ErrObjectNotFound)
		}
		return false
	default:
		return false
	}
}

func azureObjectETag(meta gcsstore.ObjectMetadata) string {
	if meta.Metageneration <= 1 {
		return protocol.FormatAzureETag(meta.Generation)
	}
	mixed := uint64(meta.Generation) ^ (uint64(meta.Metageneration-1) * 0x9E3779B97F4A7C15)
	return protocol.FormatAzureETag(int64(mixed))
}

func azureETagMatches(headerVal, azETag, md5ETag string) bool {
	if gcsstore.ETagMatches(headerVal, azETag) {
		return true
	}
	return md5ETag != "" && gcsstore.ETagMatches(headerVal, md5ETag)
}

func (h *Handler) checkAzureWriteConditions(ctx context.Context, cont, blob string, r *http.Request) error {
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	ifUnmod := strings.TrimSpace(r.Header.Get("If-Unmodified-Since"))
	ifNone := strings.TrimSpace(r.Header.Get("If-None-Match"))
	ifMod := strings.TrimSpace(r.Header.Get("If-Modified-Since"))
	if ifMatch == "" && ifUnmod == "" && ifNone == "" && ifMod == "" {
		return nil
	}
	cur, err := h.store.HeadObject(ctx, cont, blob, "")
	if errors.Is(err, gcsstore.ErrObjectNotFound) {
		if ifMatch != "" {
			return gcsstore.ErrPreconditionFailed
		}
		return nil
	}
	if err != nil {
		return err
	}
	azETag := azureObjectETag(cur)
	if blobKindFromMeta(cur.Metadata) == blobKindPage {
		if pst, ok := h.state.getPageState(ctx, h.store, cont, blob); ok && pst.ETag != "" {
			azETag = pst.ETag
		}
	}
	if ifMatch != "" {
		if !azureETagMatches(ifMatch, azETag, cur.ETag) {
			return gcsstore.ErrPreconditionFailed
		}
	} else if ifUnmod != "" {
		if iusTime, perr := http.ParseTime(ifUnmod); perr == nil {
			if cur.Updated.UTC().Truncate(time.Second).After(iusTime.UTC()) {
				return gcsstore.ErrPreconditionFailed
			}
		}
	}
	if ifNone != "" {
		if azureETagMatches(ifNone, azETag, cur.ETag) {
			return gcsstore.ErrPreconditionFailed
		}
	} else if ifMod != "" {
		if imsTime, perr := http.ParseTime(ifMod); perr == nil {
			if !cur.Updated.UTC().Truncate(time.Second).After(imsTime.UTC()) {
				return gcsstore.ErrPreconditionFailed
			}
		}
	}
	return nil
}

func checkAzureETagCond(meta gcsstore.ObjectMetadata, r *http.Request) error {
	azETag := azureObjectETag(meta)
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	ifUnmod := strings.TrimSpace(r.Header.Get("If-Unmodified-Since"))
	ifNone := strings.TrimSpace(r.Header.Get("If-None-Match"))
	ifMod := strings.TrimSpace(r.Header.Get("If-Modified-Since"))
	if ifMatch != "" {
		if !azureETagMatches(ifMatch, azETag, meta.ETag) {
			return gcsstore.ErrPreconditionFailed
		}
	} else if ifUnmod != "" {
		if iusTime, perr := http.ParseTime(ifUnmod); perr == nil {
			if meta.Updated.UTC().Truncate(time.Second).After(iusTime.UTC()) {
				return gcsstore.ErrPreconditionFailed
			}
		}
	}
	if ifNone != "" {
		if azureETagMatches(ifNone, azETag, meta.ETag) {
			return gcsstore.ErrNotModified
		}
	} else if ifMod != "" {
		if imsTime, perr := http.ParseTime(ifMod); perr == nil {
			if !meta.Updated.UTC().Truncate(time.Second).After(imsTime.UTC()) {
				return gcsstore.ErrNotModified
			}
		}
	}
	return nil
}

func firstStr(a, b string) string {
	if s := strings.TrimSpace(a); s != "" {
		return s
	}
	return b
}
