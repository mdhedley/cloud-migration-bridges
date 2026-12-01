package s3adv

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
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

const streamBufSize = 64 * 1024

// HandlerOptions configures the AWS S3 Advanced REST-XML handler.
type HandlerOptions struct {
	Store         gcsstore.Backend
	FaultChecker  *bridgeboot.FaultChecker
	SigV4Verifier *auth.SigV4Verifier
	Metrics       *telemetry.Metrics
	Semantics     *semantics.Evaluator
	UBLAEnabled   bool
	Clock         func() time.Time
}

// Handler implements AWS S3 REST-XML over gcsstore.Backend.
type Handler struct {
	store        gcsstore.Backend
	faultChecker *bridgeboot.FaultChecker
	sigv4        *auth.SigV4Verifier
	metrics      *telemetry.Metrics
	semantics    *semantics.Evaluator
	ublaEnabled  bool
	clock        func() time.Time

	mu      sync.Mutex
	uploads map[string]*multipartUpload
}

// NewHandler constructs an S3 Handler.
func NewHandler(opts HandlerOptions) *Handler {
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Handler{
		store:        opts.Store,
		faultChecker: opts.FaultChecker,
		sigv4:        opts.SigV4Verifier,
		metrics:      opts.Metrics,
		semantics:    opts.Semantics,
		ublaEnabled:  opts.UBLAEnabled,
		clock:        clock,
		uploads:      make(map[string]*multipartUpload),
	}
}

// UBLAEnabledFromEnv reads S3_UBLA_ENABLED (or BRIDGE_S3_UBLA_ENABLED), defaulting to true.
func UBLAEnabledFromEnv() bool {
	for _, key := range []string{"S3_UBLA_ENABLED", "BRIDGE_S3_UBLA_ENABLED"} {
		if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
			if v, err := strconv.ParseBool(raw); err == nil {
				return v
			}
		}
	}
	return true
}

// OperationClassifier maps an S3 REST-XML request to a cpguard.EvalRequest.
func (h *Handler) OperationClassifier(r *http.Request, _ protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	bucket, key := protocol.SplitBucketKey(r.URL.Path)
	q := r.URL.Query()
	if bucket == "" {
		return cpguard.EvalRequest{
			Operation: "ListBuckets",
			Class:     cpguard.ClassControlRead,
			Resource:  "s3",
		}, true
	}
	if key == "" {
		if r.Method == http.MethodPost && q.Has("delete") {
			return cpguard.EvalRequest{
				Operation: "DeleteObjects",
				Class:     cpguard.ClassData,
				Resource:  bucket,
			}, true
		}
		switch r.Method {
		case http.MethodPut:
			op := "PutBucketConfig"
			if len(q) == 0 {
				op = "CreateBucket"
			}
			return cpguard.EvalRequest{
				Operation: op,
				Class:     cpguard.ClassControlWrite,
				Resource:  bucket,
				Checker:   h.bucketExistsChecker,
			}, true
		case http.MethodDelete:
			if q.Has("tagging") || q.Has("lifecycle") {
				return cpguard.EvalRequest{
					Operation: "DeleteBucketConfig",
					Class:     cpguard.ClassControlWrite,
					Resource:  bucket,
					Checker:   h.bucketExistsChecker,
				}, true
			}
			return cpguard.EvalRequest{
				Operation: "DeleteBucket",
				Class:     cpguard.ClassControlDestructive,
				Resource:  bucket,
			}, true
		default:
			return cpguard.EvalRequest{
				Operation: "ListOrHeadBucket",
				Class:     cpguard.ClassData,
				Resource:  bucket,
			}, true
		}
	}
	return cpguard.EvalRequest{
		Operation: r.Method + "_Object",
		Class:     cpguard.ClassData,
		Resource:  bucket + "/" + key,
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

// ExtractAuditTarget supplies bucket/object Layer 4 audit metadata.
func ExtractAuditTarget(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "storage.googleapis.com"}
	}
	bucket, key := protocol.SplitBucketKey(r.URL.Path)
	res := bucket
	gcpRes := "//storage.googleapis.com/projects/_/buckets/" + bucket
	if key != "" {
		res = bucket + "/" + key
		gcpRes += "/objects/" + key
	}
	return audit.TargetInfo{
		Resource:    res,
		RawKey:      key,
		GCPService:  "storage.googleapis.com",
		GCPResource: gcpRes,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if h.faultChecker != nil {
		if err := h.faultChecker.Check(ctx, "storage", "gcs", "s3"); err != nil {
			switch status.Code(err) {
			case codes.ResourceExhausted:
				w.Header().Set("Retry-After", "2")
				h.writeS3ErrOrigin(w, r, http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.", "", "", errmap.OriginGCPQuota)
			case codes.Unavailable, codes.Aborted:
				w.Header().Set("Retry-After", "2")
				h.writeS3ErrOrigin(w, r, http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.", "", "", errmap.OriginGCPBackend)
			case codes.PermissionDenied:
				h.writeS3ErrOrigin(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.", "", "", errmap.OriginGCPIAM)
			case codes.DeadlineExceeded:
				h.writeS3ErrOrigin(w, r, http.StatusGatewayTimeout, "RequestTimeout", "Request timed out.", "", "", errmap.OriginGCPBackend)
			default:
				h.writeS3ErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "Upstream storage failure.", "", "", errmap.OriginGCPBackend)
			}
			return
		}
	}

	bucket, key := protocol.SplitBucketKey(r.URL.Path)
	q := r.URL.Query()

	if bucket == "" {
		if r.Method == http.MethodGet {
			h.handleListBuckets(w, r)
			return
		}
		h.writeS3Err(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported method at service root.", "", "")
		return
	}

	if key == "" {
		h.handleBucket(w, r, bucket, q)
		return
	}
	h.handleObject(w, r, bucket, key, q)
}

func (h *Handler) handleListBuckets(w http.ResponseWriter, r *http.Request) {
	buckets, err := h.store.ListBuckets(r.Context())
	if err != nil {
		h.writeStoreErr(w, r, "", "", err)
		return
	}
	var list []s3BucketXML
	for _, b := range buckets {
		list = append(list, s3BucketXML{
			Name:         b.Name,
			CreationDate: b.Created.UTC().Format(time.RFC3339),
		})
	}
	res := listAllMyBucketsResult{
		Xmlns:   s3XMLNS,
		Owner:   s3OwnerXML{ID: "bridge-owner", DisplayName: "gcp-migration-bridge"},
		Buckets: s3BucketsList{Bucket: list},
	}
	h.writeXMLOK(w, http.StatusOK, res)
}

func (h *Handler) handleBucket(w http.ResponseWriter, r *http.Request, bucket string, q url.Values) {
	ctx := r.Context()

	if r.Method == http.MethodPost && q.Has("delete") {
		h.handleDeleteObjects(w, r, bucket)
		return
	}

	switch r.Method {
	case http.MethodPut:
		if q.Has("tagging") {
			raw, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
			if err != nil {
				h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Failed to read Tagging XML.", bucket, "")
				return
			}
			var tx taggingXML
			if err := xml.Unmarshal(raw, &tx); err != nil {
				h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed Tagging XML.", bucket, "")
				return
			}
			tags := make(map[string]string, len(tx.TagSet.Tag))
			for _, t := range tx.TagSet.Tag {
				tags[t.Key] = t.Value
			}
			if err := h.store.SetBucketTags(ctx, bucket, tags); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if q.Has("versioning") {
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
			var vc versioningConfigXML
			if err := xml.Unmarshal(raw, &vc); err != nil {
				h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed VersioningConfiguration XML.", bucket, "")
				return
			}
			if err := h.store.SetBucketVersioning(ctx, bucket, vc.Status); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusOK)
			return
		}
		if q.Has("object-lock") {
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
			var ol objectLockConfigXML
			if err := xml.Unmarshal(raw, &ol); err != nil {
				h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed ObjectLockConfiguration XML.", bucket, "")
				return
			}
			cfg := gcsstore.BucketLockConfig{Enabled: strings.EqualFold(ol.ObjectLockEnabled, "Enabled")}
			if ol.Rule != nil && ol.Rule.DefaultRetention != nil {
				cfg.DefaultMode = gcsstore.RetentionMode(strings.ToUpper(ol.Rule.DefaultRetention.Mode))
				cfg.DefaultDays = ol.Rule.DefaultRetention.Days
				cfg.DefaultYears = ol.Rule.DefaultRetention.Years
			}
			if err := h.store.SetBucketObjectLock(ctx, bucket, cfg); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusOK)
			return
		}
		if q.Has("lifecycle") {
			raw, _ := io.ReadAll(io.LimitReader(r.Body, 512*1024))
			if err := h.store.SetBucketLifecycle(ctx, bucket, raw); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusOK)
			return
		}

		if q.Has("acl") {
			if !h.checkACLGrant(ctx, w, r, "PutBucketAcl", bucket, "", true) {
				return
			}
			if _, err := h.store.HeadBucket(ctx, bucket); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusOK)
			return
		}
		if !h.checkACLGrant(ctx, w, r, "CreateBucket", bucket, "", false) {
			return
		}

		lockEnabled := strings.EqualFold(strings.TrimSpace(r.Header.Get("x-amz-bucket-object-lock-enabled")), "true")
		_, err := h.store.CreateBucket(ctx, bucket, lockEnabled)
		if err != nil {
			if errors.Is(err, gcsstore.ErrBucketAlreadyExists) {
				h.writeS3Err(w, r, http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.", bucket, "")
				return
			}
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		w.Header().Set("Location", "http://"+bucket+".s3.amazonaws.com/")
		w.Header().Set("X-Amz-Bucket-Arn", "arn:aws:s3:::"+bucket)
		w.WriteHeader(http.StatusOK)

	case http.MethodHead:
		if _, err := h.store.HeadBucket(ctx, bucket); err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		w.Header().Set("X-Amz-Bucket-Region", "us-east-1")
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		if q.Has("tagging") {
			if err := h.store.SetBucketTags(ctx, bucket, nil); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if q.Has("lifecycle") {
			if err := h.store.SetBucketLifecycle(ctx, bucket, nil); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err := h.store.DeleteBucket(ctx, bucket); err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		w.WriteHeader(http.StatusNoContent)

	case http.MethodGet:
		if q.Has("tagging") {
			tags, err := h.store.GetBucketTags(ctx, bucket)
			if err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			// Return 200 <Tagging><TagSet/></Tagging> cleanly even when bucket has 0 tags!
			h.writeXMLOK(w, http.StatusOK, buildTaggingXML(tags))
			return
		}
		if q.Has("versioning") {
			info, err := h.store.HeadBucket(ctx, bucket)
			if err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			h.writeXMLOK(w, http.StatusOK, versioningConfigXML{Xmlns: s3XMLNS, Status: info.Versioning})
			return
		}
		if q.Has("object-lock") {
			cfg, err := h.store.GetBucketObjectLock(ctx, bucket)
			if err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			res := objectLockConfigXML{Xmlns: s3XMLNS}
			if cfg.Enabled {
				res.ObjectLockEnabled = "Enabled"
			}
			if cfg.DefaultMode != "" {
				res.Rule = &objectLockRuleXML{
					DefaultRetention: &defaultRetentionXML{
						Mode:  string(cfg.DefaultMode),
						Days:  cfg.DefaultDays,
						Years: cfg.DefaultYears,
					},
				}
			}
			h.writeXMLOK(w, http.StatusOK, res)
			return
		}
		if q.Has("lifecycle") {
			raw, err := h.store.GetBucketLifecycle(ctx, bucket)
			if err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			if len(raw) == 0 {
				h.writeS3Err(w, r, http.StatusNotFound, "NoSuchLifecycleConfiguration", "The lifecycle configuration does not exist.", bucket, "")
				return
			}
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.Header().Set("Content-Type", protocol.ContentTypeS3XML)
			w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
			return
		}
		if q.Has("uploads") {
			if _, err := h.store.HeadBucket(ctx, bucket); err != nil {
				h.writeStoreErr(w, r, bucket, "", err)
				return
			}
			h.handleListMultipartUploads(w, bucket)
			return
		}
		if q.Has("versions") {
			h.handleListVersions(w, r, bucket, q)
			return
		}
		h.handleListObjects(w, r, bucket, q)

	default:
		h.writeS3Err(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported method for bucket.", bucket, "")
	}
}

func (h *Handler) handleDeleteObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	ctx := r.Context()
	if _, err := h.store.HeadBucket(ctx, bucket); err != nil {
		h.writeStoreErr(w, r, bucket, "", err)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
	if err != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Failed to read Delete XML.", bucket, "")
		return
	}
	var req deleteObjectsRequest
	if err := xml.Unmarshal(raw, &req); err != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed Delete XML.", bucket, "")
		return
	}
	bypassGov := strings.EqualFold(r.Header.Get("x-amz-bypass-governance-retention"), "true")
	res := deleteResultXML{Xmlns: s3XMLNS}
	for _, obj := range req.Objects {
		out, derr := h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
			Bucket:           bucket,
			Name:             obj.Key,
			VersionID:        obj.VersionId,
			BypassGovernance: bypassGov,
		})
		if derr != nil {
			res.Errors = append(res.Errors, deleteErrorXML{
				Key:       obj.Key,
				VersionId: obj.VersionId,
				Code:      "AccessDenied",
				Message:   "Access Denied",
			})
			continue
		}
		if !req.Quiet {
			res.Deleted = append(res.Deleted, deletedEntryXML{
				Key:                   obj.Key,
				VersionId:             obj.VersionId,
				DeleteMarker:          out.DeleteMarker,
				DeleteMarkerVersionId: out.VersionID,
			})
		}
	}
	h.writeXMLOK(w, http.StatusOK, res)
}

func s3URLEncode(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

func (h *Handler) handleListObjects(w http.ResponseWriter, r *http.Request, bucket string, q url.Values) {
	encType := q.Get("encoding-type")
	if encType != "" && encType != "url" {
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidArgument", "Invalid Encoding Method specified in Request.", bucket, "", errmap.OriginBridgeValidation)
		return
	}
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidArgument", "Argument maxKeys must be a non-negative integer.", bucket, "", errmap.OriginBridgeValidation)
			return
		}
		maxKeys = n
	}
	isV2 := q.Get("list-type") == "2"
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	startAfter := ""
	if isV2 {
		startAfter = q.Get("start-after")
	}
	token := q.Get("continuation-token")
	if token == "" {
		token = q.Get("marker")
	}

	var out gcsstore.ListObjectsOutput
	if maxKeys == 0 {
		if _, err := h.store.HeadBucket(r.Context(), bucket); err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
	} else {
		var err error
		out, err = h.store.ListObjects(r.Context(), gcsstore.ListObjectsInput{
			Bucket:            bucket,
			Prefix:            prefix,
			Delimiter:         delimiter,
			StartAfter:        startAfter,
			ContinuationToken: token,
			MaxKeys:           maxKeys,
		})
		if err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
	}

	encode := func(s string) string {
		if encType == "url" && s != "" {
			return s3URLEncode(s)
		}
		return s
	}

	var contents []s3ObjectXML
	for _, o := range out.Objects {
		contents = append(contents, s3ObjectXML{
			Key:          encode(o.Name),
			LastModified: o.Updated.UTC().Format(time.RFC3339),
			ETag:         o.ETag,
			Size:         o.Size,
			StorageClass: gcsStorageClassToS3(o),
			Owner:        s3OwnerXML{ID: "bridge-owner", DisplayName: "gcp-migration-bridge"},
		})
	}
	var prefixes []s3PrefixXML
	for _, p := range out.CommonPrefixes {
		prefixes = append(prefixes, s3PrefixXML{Prefix: encode(p)})
	}
	if isV2 {
		res := listObjectsV2Result{
			Xmlns:                 s3XMLNS,
			Name:                  bucket,
			Prefix:                encode(prefix),
			Delimiter:             encode(delimiter),
			StartAfter:            encode(startAfter),
			EncodingType:          encType,
			KeyCount:              len(contents) + len(prefixes),
			MaxKeys:               maxKeys,
			IsTruncated:           out.IsTruncated,
			ContinuationToken:     q.Get("continuation-token"),
			NextContinuationToken: out.NextToken,
			Contents:              contents,
			CommonPrefixes:        prefixes,
		}
		h.writeXMLOK(w, http.StatusOK, res)
		return
	}
	res := listObjectsV1Result{
		Xmlns:          s3XMLNS,
		Name:           bucket,
		Prefix:         encode(prefix),
		Marker:         encode(q.Get("marker")),
		NextMarker:     encode(out.NextToken),
		MaxKeys:        maxKeys,
		Delimiter:      encode(delimiter),
		EncodingType:   encType,
		IsTruncated:    out.IsTruncated,
		Contents:       contents,
		CommonPrefixes: prefixes,
	}
	h.writeXMLOK(w, http.StatusOK, res)
}

func (h *Handler) handleListVersions(w http.ResponseWriter, r *http.Request, bucket string, q url.Values) {
	encType := q.Get("encoding-type")
	if encType != "" && encType != "url" {
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidArgument", "Invalid Encoding Method specified in Request.", bucket, "", errmap.OriginBridgeValidation)
		return
	}
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidArgument", "Argument maxKeys must be a non-negative integer.", bucket, "", errmap.OriginBridgeValidation)
			return
		}
		maxKeys = n
	}
	var out gcsstore.ListObjectsOutput
	if maxKeys == 0 {
		if _, err := h.store.HeadBucket(r.Context(), bucket); err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
	} else {
		var err error
		out, err = h.store.ListObjects(r.Context(), gcsstore.ListObjectsInput{
			Bucket:            bucket,
			Prefix:            q.Get("prefix"),
			Delimiter:         q.Get("delimiter"),
			ContinuationToken: q.Get("key-marker"),
			MaxKeys:           maxKeys,
			IncludeVersions:   true,
		})
		if err != nil {
			h.writeStoreErr(w, r, bucket, "", err)
			return
		}
	}
	encode := func(s string) string {
		if encType == "url" && s != "" {
			return s3URLEncode(s)
		}
		return s
	}
	var vers []s3VersionXML
	var dms []s3DelMarkerXML
	for _, o := range out.Objects {
		vid := o.VersionID
		if vid == "" {
			vid = "null"
		}
		if o.DeleteMarker {
			dms = append(dms, s3DelMarkerXML{
				Key:          encode(o.Name),
				VersionId:    vid,
				IsLatest:     o.IsLatest,
				LastModified: o.Updated.UTC().Format(time.RFC3339),
				Owner:        s3OwnerXML{ID: "bridge-owner", DisplayName: "gcp-migration-bridge"},
			})
			continue
		}
		vers = append(vers, s3VersionXML{
			Key:          encode(o.Name),
			VersionId:    vid,
			IsLatest:     o.IsLatest,
			LastModified: o.Updated.UTC().Format(time.RFC3339),
			ETag:         o.ETag,
			Size:         o.Size,
			StorageClass: gcsStorageClassToS3(o),
			Owner:        s3OwnerXML{ID: "bridge-owner", DisplayName: "gcp-migration-bridge"},
		})
	}
	var prefixes []s3PrefixXML
	for _, p := range out.CommonPrefixes {
		prefixes = append(prefixes, s3PrefixXML{Prefix: encode(p)})
	}
	res := listVersionsResult{
		Xmlns:           s3XMLNS,
		Name:            bucket,
		Prefix:          encode(q.Get("prefix")),
		KeyMarker:       encode(q.Get("key-marker")),
		VersionIdMarker: q.Get("version-id-marker"),
		NextKeyMarker:   encode(out.NextToken),
		MaxKeys:         maxKeys,
		Delimiter:       encode(q.Get("delimiter")),
		EncodingType:    encType,
		IsTruncated:     out.IsTruncated,
		Version:         vers,
		DeleteMarker:    dms,
		CommonPrefixes:  prefixes,
	}
	h.writeXMLOK(w, http.StatusOK, res)
}

func (h *Handler) handleListMultipartUploads(w http.ResponseWriter, bucket string) {
	h.mu.Lock()
	var items []s3UploadEntry
	for _, u := range h.uploads {
		if u.Bucket == bucket {
			items = append(items, s3UploadEntry{
				Key:          u.Key,
				UploadId:     u.UploadID,
				StorageClass: u.StorageClass,
				Initiated:    u.Initiated.UTC().Format(time.RFC3339),
			})
		}
	}
	h.mu.Unlock()
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	h.writeXMLOK(w, http.StatusOK, listMultipartUploadsResult{
		Xmlns:   s3XMLNS,
		Bucket:  bucket,
		Uploads: items,
	})
}

func (h *Handler) handleObject(w http.ResponseWriter, r *http.Request, bucket, key string, q url.Values) {
	ctx := r.Context()

	if r.Method == http.MethodPost && q.Has("uploads") {
		h.handleCreateMultipart(w, r, bucket, key)
		return
	}
	if r.Method == http.MethodPost && q.Has("uploadId") {
		h.handleCompleteMultipart(w, r, bucket, key, q.Get("uploadId"))
		return
	}
	if r.Method == http.MethodDelete && q.Has("uploadId") {
		h.handleAbortMultipart(w, r, bucket, key, q.Get("uploadId"))
		return
	}
	if r.Method == http.MethodGet && q.Has("uploadId") {
		h.handleListParts(w, r, bucket, key, q.Get("uploadId"))
		return
	}
	if r.Method == http.MethodPut && q.Has("uploadId") && q.Has("partNumber") {
		h.handleUploadPart(w, r, bucket, key, q.Get("uploadId"), q.Get("partNumber"))
		return
	}

	if q.Has("tagging") {
		h.handleObjectTagging(w, r, bucket, key, q.Get("versionId"))
		return
	}
	if q.Has("retention") {
		h.handleObjectRetention(w, r, bucket, key, q.Get("versionId"))
		return
	}
	if q.Has("legal-hold") {
		h.handleObjectLegalHold(w, r, bucket, key, q.Get("versionId"))
		return
	}
	if q.Has("acl") && r.Method == http.MethodPut {
		if !h.checkACLGrant(ctx, w, r, "PutObjectAcl", bucket, key, true) {
			return
		}
		if _, err := h.store.HeadObject(ctx, bucket, key, q.Get("versionId")); err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		w.WriteHeader(http.StatusOK)
		return
	}

	switch r.Method {
	case http.MethodPut:
		if copySrc := strings.TrimSpace(r.Header.Get("x-amz-copy-source")); copySrc != "" {
			h.handleCopyObject(w, r, bucket, key, copySrc)
			return
		}
		h.handlePutObject(w, r, bucket, key)
	case http.MethodGet, http.MethodHead:
		h.handleGetOrHeadObject(w, r, bucket, key, q)
	case http.MethodDelete:
		bypass := strings.EqualFold(r.Header.Get("x-amz-bypass-governance-retention"), "true")
		out, err := h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
			Bucket:           bucket,
			Name:             key,
			VersionID:        q.Get("versionId"),
			BypassGovernance: bypass,
		})
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		if out.DeleteMarker {
			w.Header().Set("X-Amz-Delete-Marker", "true")
		}
		if out.VersionID != "" {
			w.Header().Set("X-Amz-Version-Id", out.VersionID)
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		h.writeS3Err(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported method for object.", bucket, key)
	}
}

func (h *Handler) decodeObjectBody(r *http.Request) (io.Reader, *protocol.AWSChunkedDecoder, string, error) {
	contentEnc := r.Header.Get("Content-Encoding")
	if !protocol.IsAWSChunkedRequest(r) {
		return r.Body, nil, contentEnc, nil
	}
	opts, err := protocol.AWSChunkedOptionsFromRequest(r)
	if err != nil {
		return nil, nil, contentEnc, err
	}
	if streaming, ok := auth.StreamingSigV4FromContext(r.Context()); ok && streaming != nil {
		streaming.WireOptions(&opts)
	} else if opts.RequireChunkSignatures && h.sigv4 != nil {
		principal, hasPrincipal := auth.PrincipalFromContext(r.Context())
		hasSessionToken := strings.TrimSpace(r.Header.Get("X-Amz-Security-Token")) != "" ||
			(r.URL != nil && strings.TrimSpace(r.URL.Query().Get("X-Amz-Security-Token")) != "")
		if !hasPrincipal || principal.AuthMode != auth.AuthModeWorkloadPassthrough || hasSessionToken {
			res, serr := h.sigv4.VerifyRequest(r.Context(), r)
			if serr != nil {
				return nil, nil, contentEnc, serr
			}
			if res.Streaming != nil {
				res.Streaming.WireOptions(&opts)
			}
		}
	}
	dec := protocol.NewAWSChunkedDecoder(r.Body, opts)
	return dec, dec, protocol.StripAWSChunkedEncoding(contentEnc), nil
}

func (h *Handler) handlePutObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	ctx := r.Context()
	if !h.checkACLGrant(ctx, w, r, "PutObject", bucket, key, false) {
		return
	}
	if _, err := h.store.HeadBucket(ctx, bucket); err != nil {
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}

	ret, rerr := parseS3RetentionHeaders(r.Header)
	if rerr != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", rerr.Error(), bucket, key)
		return
	}
	legalHold := strings.EqualFold(strings.TrimSpace(r.Header.Get("x-amz-object-lock-legal-hold")), "ON")

	bodyReader, dec, strippedCE, err := h.decodeObjectBody(r)
	if err != nil {
		h.writeBodyDecodeErr(w, r, bucket, key, err)
		return
	}

	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		ct = "binary/octet-stream"
	}

	gcsSC, s3SC := s3ToGCSStorageClass(r.Header.Get("x-amz-storage-class"))
	meta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:             bucket,
		Name:               key,
		Body:               bodyReader,
		ContentType:        ct,
		ContentEncoding:    strippedCE,
		ContentDisposition: r.Header.Get("Content-Disposition"),
		ContentLanguage:    r.Header.Get("Content-Language"),
		CacheControl:       r.Header.Get("Cache-Control"),
		StorageClass:       gcsSC,
		S3StorageClass:     s3SC,
		Metadata:           extractS3Metadata(r.Header),
		Tags:               parseS3TagsHeader(r.Header.Get("x-amz-tagging")),
		Retention:          ret,
		LegalHold:          legalHold,
		IfMatch:            r.Header.Get("If-Match"),
		IfUnmodifiedSince:  r.Header.Get("If-Unmodified-Since"),
		IfNoneMatch:        r.Header.Get("If-None-Match"),
		ExpectedMD5Base64:  strings.TrimSpace(r.Header.Get("Content-MD5")),
		ExpectedCRC32:      strings.TrimSpace(r.Header.Get("x-amz-checksum-crc32")),
		ExpectedCRC32C:     strings.TrimSpace(r.Header.Get("x-amz-checksum-crc32c")),
		ExpectedCRC64NVME:  strings.TrimSpace(r.Header.Get("x-amz-checksum-crc64nvme")),
		ExpectedSHA1:       strings.TrimSpace(r.Header.Get("x-amz-checksum-sha1")),
		ExpectedSHA256:     strings.TrimSpace(r.Header.Get("x-amz-checksum-sha256")),
	})
	if err != nil {
		h.writePutErr(w, r, bucket, key, err)
		return
	}

	algo := strings.ToUpper(strings.TrimSpace(r.Header.Get("x-amz-sdk-checksum-algorithm")))
	if dec != nil {
		for k, vs := range dec.Trailers() {
			if alg, ok := protocol.ParseChecksumHeaderName(k); ok && algo == "" {
				algo = string(alg)
			}
			_ = vs
		}
	}
	if algo == "" {
		algo = inferChecksumAlgorithm(r.Header)
	}
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	if meta.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", meta.VersionID)
	}
	stampS3ChecksumHeaders(w.Header(), meta.Checksums, algo, true)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleGetOrHeadObject(w http.ResponseWriter, r *http.Request, bucket, key string, q url.Values) {
	ctx := r.Context()
	verID := q.Get("versionId")
	ifMatch := r.Header.Get("If-Match")
	ifUnmod := r.Header.Get("If-Unmodified-Since")
	ifNone := r.Header.Get("If-None-Match")
	ifMod := r.Header.Get("If-Modified-Since")

	var hasRange bool
	var rStart, rEnd int64
	if rngHdr := strings.TrimSpace(r.Header.Get("Range")); rngHdr != "" {
		var ok bool
		rStart, rEnd, ok = parseS3Range(rngHdr)
		if !ok {
			meta, herr := h.store.HeadObject(ctx, bucket, key, verID)
			if herr != nil {
				h.writeStoreErr(w, r, bucket, key, herr)
				return
			}
			if cerr := gcsstore.CheckPreconditions(&meta, ifMatch, ifUnmod, ifNone, ifMod, false); cerr != nil {
				h.writeStoreErr(w, r, bucket, key, cerr)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			h.writeS3ErrOrigin(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable.", bucket, key, errmap.OriginBridgeValidation)
			return
		}
		hasRange = true
	}

	if r.Method == http.MethodHead && !hasRange {
		meta, err := h.store.HeadObject(ctx, bucket, key, verID)
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		if cerr := gcsstore.CheckPreconditions(&meta, ifMatch, ifUnmod, ifNone, ifMod, false); cerr != nil {
			h.writeStoreErr(w, r, bucket, key, cerr)
			return
		}
		h.stampS3ObjectHeaders(w, r, meta, q, false, 0, 0, meta.Size)
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}

	got, err := h.store.GetObject(ctx, gcsstore.GetObjectInput{
		Bucket:            bucket,
		Name:              key,
		VersionID:         verID,
		HasRange:          hasRange,
		RangeStart:        rStart,
		RangeEnd:          rEnd,
		IfMatch:           ifMatch,
		IfUnmodifiedSince: ifUnmod,
		IfNoneMatch:       ifNone,
		IfModifiedSince:   ifMod,
	})
	if err != nil {
		if errors.Is(err, gcsstore.ErrNotModified) {
			protocol.SetS3CommonHeaders(w.Header(), "", "")
			w.WriteHeader(http.StatusNotModified)
			return
		}
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}
	defer got.Body.Close()

	respLen := got.Metadata.Size
	status := http.StatusOK
	if got.PartialRange {
		respLen = got.RangeEnd - got.RangeStart + 1
		status = http.StatusPartialContent
	}
	h.stampS3ObjectHeaders(w, r, got.Metadata, q, got.PartialRange, got.RangeStart, got.RangeEnd, got.TotalSize)
	w.Header().Set("Content-Length", strconv.FormatInt(respLen, 10))
	w.WriteHeader(status)
	if r.Method == http.MethodHead {
		return
	}
	buf := make([]byte, streamBufSize)
	_, _ = io.CopyBuffer(w, got.Body, buf)
}

func (h *Handler) stampS3ObjectHeaders(
	w http.ResponseWriter,
	r *http.Request,
	meta gcsstore.ObjectMetadata,
	q url.Values,
	partial bool, rStart, rEnd, totalSize int64,
) {
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	ct := meta.ContentType
	if ov := q.Get("response-content-type"); ov != "" {
		ct = ov
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("Last-Modified", meta.Updated.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	if sc := gcsStorageClassToS3(meta); sc != "" && sc != "STANDARD" {
		w.Header().Set("X-Amz-Storage-Class", sc)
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
	if meta.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", meta.VersionID)
	}
	if len(meta.Tags) > 0 {
		w.Header().Set("X-Amz-Tagging-Count", strconv.Itoa(len(meta.Tags)))
	}
	if meta.Retention != nil {
		w.Header().Set("X-Amz-Object-Lock-Mode", string(meta.Retention.Mode))
		w.Header().Set("X-Amz-Object-Lock-Retain-Until-Date", meta.Retention.RetainUntil.UTC().Format(time.RFC3339))
	}
	if meta.LegalHold {
		w.Header().Set("X-Amz-Object-Lock-Legal-Hold", "ON")
	}
	for k, v := range meta.Metadata {
		w.Header().Set("X-Amz-Meta-"+k, v)
	}
	if !partial {
		if strings.EqualFold(r.Header.Get("x-amz-checksum-mode"), "ENABLED") {
			stampS3ChecksumHeaders(w.Header(), meta.Checksums, "", false)
		} else {
			stampS3ChecksumHeaders(w.Header(), meta.Checksums, "CRC32", false)
		}
	} else {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rStart, rEnd, totalSize))
	}
}

func (h *Handler) handleCopyObject(w http.ResponseWriter, r *http.Request, dstBucket, dstKey, rawSrc string) {
	if !h.checkACLGrant(r.Context(), w, r, "CopyObject", dstBucket, dstKey, false) {
		return
	}
	srcBucket, srcKey, srcVer, ok := parseCopySource(rawSrc)
	if !ok {
		h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", "Malformed x-amz-copy-source.", dstBucket, dstKey)
		return
	}
	replaceMeta := strings.EqualFold(r.Header.Get("x-amz-metadata-directive"), "REPLACE")
	replaceTags := strings.EqualFold(r.Header.Get("x-amz-tagging-directive"), "REPLACE")
	ret, rerr := parseS3RetentionHeaders(r.Header)
	if rerr != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", rerr.Error(), dstBucket, dstKey)
		return
	}
	var lh *bool
	if rawLH := strings.TrimSpace(r.Header.Get("x-amz-object-lock-legal-hold")); rawLH != "" {
		v := strings.EqualFold(rawLH, "ON")
		lh = &v
	}

	var dstGCSSC, dstS3SC string
	if rawSC := strings.TrimSpace(r.Header.Get("x-amz-storage-class")); rawSC != "" {
		dstGCSSC, dstS3SC = s3ToGCSStorageClass(rawSC)
	}

	meta, err := h.store.CopyObject(r.Context(), gcsstore.CopyObjectInput{
		SrcBucket:            srcBucket,
		SrcName:              srcKey,
		SrcVersionID:         srcVer,
		SrcIfMatch:           r.Header.Get("x-amz-copy-source-if-match"),
		SrcIfUnmodifiedSince: r.Header.Get("x-amz-copy-source-if-unmodified-since"),
		SrcIfNoneMatch:       r.Header.Get("x-amz-copy-source-if-none-match"),
		SrcIfModifiedSince:   r.Header.Get("x-amz-copy-source-if-modified-since"),
		DstBucket:            dstBucket,
		DstName:              dstKey,
		ReplaceMetadata:      replaceMeta,
		Metadata:             extractS3Metadata(r.Header),
		ContentType:          r.Header.Get("Content-Type"),
		ContentEncoding:      r.Header.Get("Content-Encoding"),
		ContentDisposition:   r.Header.Get("Content-Disposition"),
		ContentLanguage:      r.Header.Get("Content-Language"),
		CacheControl:         r.Header.Get("Cache-Control"),
		StorageClass:         dstGCSSC,
		S3StorageClass:       dstS3SC,
		ReplaceTags:          replaceTags,
		Tags:                 parseS3TagsHeader(r.Header.Get("x-amz-tagging")),
		Retention:            ret,
		LegalHold:            lh,
	})
	if err != nil {
		h.writeStoreErr(w, r, srcBucket, srcKey, err)
		return
	}
	if meta.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", meta.VersionID)
	}
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	h.writeXMLOK(w, http.StatusOK, copyObjectResult{
		Xmlns:        s3XMLNS,
		LastModified: meta.Updated.UTC().Format(time.RFC3339),
		ETag:         meta.ETag,
	})
}

func (h *Handler) handleCreateMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if !h.checkACLGrant(r.Context(), w, r, "CreateMultipartUpload", bucket, key, false) {
		return
	}
	if _, err := h.store.HeadBucket(r.Context(), bucket); err != nil {
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}
	ret, rerr := parseS3RetentionHeaders(r.Header)
	if rerr != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", rerr.Error(), bucket, key)
		return
	}
	id := uuid.NewString()
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		ct = "binary/octet-stream"
	}
	gcsSC, s3SC := s3ToGCSStorageClass(r.Header.Get("x-amz-storage-class"))
	sc := s3SC
	if sc == "" {
		sc = gcsStorageClassToS3(gcsstore.ObjectMetadata{StorageClass: gcsSC})
	}
	u := &multipartUpload{
		UploadID:          id,
		Bucket:            bucket,
		Key:               key,
		ContentType:       ct,
		StorageClass:      sc,
		Metadata:          extractS3Metadata(r.Header),
		Tags:              parseS3TagsHeader(r.Header.Get("x-amz-tagging")),
		ChecksumAlgorithm: strings.ToUpper(strings.TrimSpace(r.Header.Get("x-amz-checksum-algorithm"))),
		Retention:         ret,
		LegalHold:         strings.EqualFold(strings.TrimSpace(r.Header.Get("x-amz-object-lock-legal-hold")), "ON"),
		Initiated:         h.clock().UTC(),
		Parts:             make(map[int]multipartPart),
	}
	h.mu.Lock()
	h.uploads[id] = u
	h.mu.Unlock()
	h.writeXMLOK(w, http.StatusOK, initiateMultipartResult{
		Xmlns:    s3XMLNS,
		Bucket:   bucket,
		Key:      key,
		UploadId: id,
	})
}

func (h *Handler) handleUploadPart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, partStr string) {
	ctx := r.Context()
	partNum, err := strconv.Atoi(partStr)
	if err != nil || partNum < 1 || partNum > 10000 {
		h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", "Invalid partNumber.", bucket, key)
		return
	}
	h.mu.Lock()
	u, ok := h.uploads[uploadID]
	h.mu.Unlock()
	if !ok || u.Bucket != bucket || u.Key != key {
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}

	stagingName := fmt.Sprintf("%smpu/%s/part-%05d", gcsstore.StagingPrefix, uploadID, partNum)
	if copySrc := strings.TrimSpace(r.Header.Get("x-amz-copy-source")); copySrc != "" {
		srcBucket, srcKey, srcVer, ok := parseCopySource(copySrc)
		if !ok {
			h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", "Malformed x-amz-copy-source.", bucket, key)
			return
		}
		var hasRange bool
		var rStart, rEnd int64
		if rng := strings.TrimSpace(r.Header.Get("x-amz-copy-source-range")); rng != "" {
			var rok bool
			rStart, rEnd, rok = parseS3Range(rng)
			if !rok || rStart < 0 || rEnd < rStart {
				h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", "Malformed x-amz-copy-source-range.", bucket, key)
				return
			}
			hasRange = true
		}
		meta, err := h.store.CopyObject(ctx, gcsstore.CopyObjectInput{
			SrcBucket:            srcBucket,
			SrcName:              srcKey,
			SrcVersionID:         srcVer,
			SrcIfMatch:           r.Header.Get("x-amz-copy-source-if-match"),
			SrcIfUnmodifiedSince: r.Header.Get("x-amz-copy-source-if-unmodified-since"),
			SrcIfNoneMatch:       r.Header.Get("x-amz-copy-source-if-none-match"),
			SrcIfModifiedSince:   r.Header.Get("x-amz-copy-source-if-modified-since"),
			HasSrcRange:          hasRange,
			SrcRangeStart:        rStart,
			SrcRangeEnd:          rEnd,
			DstBucket:            bucket,
			DstName:              stagingName,
		})
		if err != nil {
			h.writeStoreErr(w, r, srcBucket, srcKey, err)
			return
		}
		h.mu.Lock()
		if cur, stillExists := h.uploads[uploadID]; !stillExists || cur != u {
			h.mu.Unlock()
			_, _ = h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: bucket, Name: stagingName, HardDelete: true})
			h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
			return
		}
		u.Parts[partNum] = multipartPart{
			PartNumber:  partNum,
			StagingName: stagingName,
			ETag:        meta.ETag,
			Size:        meta.Size,
			Updated:     meta.Updated,
		}
		h.mu.Unlock()
		h.writeXMLOK(w, http.StatusOK, copyPartResult{
			Xmlns:        s3XMLNS,
			LastModified: meta.Updated.UTC().Format(time.RFC3339),
			ETag:         meta.ETag,
		})
		return
	}

	bodyReader, _, _, err := h.decodeObjectBody(r)
	if err != nil {
		h.writeBodyDecodeErr(w, r, bucket, key, err)
		return
	}
	meta, err := h.store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:            bucket,
		Name:              stagingName,
		Body:              bodyReader,
		ExpectedMD5Base64: strings.TrimSpace(r.Header.Get("Content-MD5")),
		ExpectedCRC32:     strings.TrimSpace(r.Header.Get("x-amz-checksum-crc32")),
		ExpectedCRC32C:    strings.TrimSpace(r.Header.Get("x-amz-checksum-crc32c")),
		ExpectedCRC64NVME: strings.TrimSpace(r.Header.Get("x-amz-checksum-crc64nvme")),
		ExpectedSHA1:      strings.TrimSpace(r.Header.Get("x-amz-checksum-sha1")),
		ExpectedSHA256:    strings.TrimSpace(r.Header.Get("x-amz-checksum-sha256")),
	})
	if err != nil {
		h.writePutErr(w, r, bucket, key, err)
		return
	}
	h.mu.Lock()
	if cur, stillExists := h.uploads[uploadID]; !stillExists || cur != u {
		h.mu.Unlock()
		_, _ = h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: bucket, Name: stagingName, HardDelete: true})
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}
	u.Parts[partNum] = multipartPart{
		PartNumber:  partNum,
		StagingName: stagingName,
		ETag:        meta.ETag,
		Size:        meta.Size,
		Updated:     meta.Updated,
	}
	h.mu.Unlock()
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.Header().Set("ETag", meta.ETag)
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleCompleteMultipart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	ctx := r.Context()
	h.mu.Lock()
	u, ok := h.uploads[uploadID]
	h.mu.Unlock()
	if !ok || u.Bucket != bucket || u.Key != key {
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
	if err != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Failed to read CompleteMultipartUpload XML.", bucket, key)
		return
	}
	var req completeMultipartRequest
	if err := xml.Unmarshal(raw, &req); err != nil || len(req.Parts) == 0 {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed CompleteMultipartUpload XML.", bucket, key)
		return
	}

	h.mu.Lock()
	if cur, stillExists := h.uploads[uploadID]; !stillExists || cur != u {
		h.mu.Unlock()
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}
	partsCopy := make(map[int]multipartPart, len(u.Parts))
	for k, v := range u.Parts {
		partsCopy[k] = v
	}
	h.mu.Unlock()

	prevNum := 0
	orderedParts := make([]multipartPart, 0, len(req.Parts))
	for _, p := range req.Parts {
		if p.PartNumber <= prevNum {
			h.writeS3Err(w, r, http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order. Parts list must be specified in order by part number.", bucket, key)
			return
		}
		prevNum = p.PartNumber
		staged, exists := partsCopy[p.PartNumber]
		if !exists {
			h.writeS3Err(w, r, http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found.", bucket, key)
			return
		}
		if strings.Trim(strings.TrimSpace(p.ETag), `"`) != strings.Trim(staged.ETag, `"`) {
			h.writeS3Err(w, r, http.StatusBadRequest, "InvalidPart", "ETag mismatch on multipart upload part.", bucket, key)
			return
		}
		orderedParts = append(orderedParts, staged)
	}

	var sources []gcsstore.ComposeSource
	md5Concat := md5.New()
	for idx, staged := range orderedParts {
		if idx < len(orderedParts)-1 && staged.Size < minMultipartPart {
			h.writeS3Err(w, r, http.StatusBadRequest, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed size.", bucket, key)
			return
		}
		if b, decErr := hex.DecodeString(strings.Trim(staged.ETag, `"`)); decErr == nil {
			_, _ = md5Concat.Write(b)
		}
		sources = append(sources, gcsstore.ComposeSource{Bucket: bucket, Name: staged.StagingName})
	}

	gcsSC, s3SC := s3ToGCSStorageClass(u.StorageClass)
	multipartETag := fmt.Sprintf(`"%s-%d"`, hex.EncodeToString(md5Concat.Sum(nil)), len(req.Parts))
	meta, err := gcsstore.ComposeTree(ctx, h.store, gcsstore.ComposeInput{
		Bucket:         bucket,
		DestName:       key,
		Sources:        sources,
		ContentType:    u.ContentType,
		StorageClass:   gcsSC,
		S3StorageClass: s3SC,
		Metadata:       u.Metadata,
		Tags:           u.Tags,
		ETagOverride:   multipartETag,
		Retention:      u.Retention,
		LegalHold:      u.LegalHold,
	})
	if err != nil {
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}

	for _, p := range partsCopy {
		_, _ = h.store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: bucket, Name: p.StagingName, HardDelete: true})
	}
	h.mu.Lock()
	delete(h.uploads, uploadID)
	h.mu.Unlock()

	if meta.VersionID != "" {
		w.Header().Set("X-Amz-Version-Id", meta.VersionID)
	}
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	res := completeMultipartResult{
		Xmlns:    s3XMLNS,
		Location: fmt.Sprintf("http://%s/%s/%s", r.Host, bucket, key),
		Bucket:   bucket,
		Key:      key,
		ETag:     meta.ETag,
	}
	switch u.ChecksumAlgorithm {
	case "CRC32":
		res.ChecksumCRC32 = meta.Checksums.CRC32Base64
	case "CRC32C":
		res.ChecksumCRC32C = meta.Checksums.CRC32CBase64
	case "SHA1":
		res.ChecksumSHA1 = meta.Checksums.SHA1Base64
	case "SHA256":
		res.ChecksumSHA256 = meta.Checksums.SHA256Base64
	}
	h.writeXMLOK(w, http.StatusOK, res)
}

func (h *Handler) handleAbortMultipart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	h.mu.Lock()
	u, ok := h.uploads[uploadID]
	if !ok || u.Bucket != bucket || u.Key != key {
		h.mu.Unlock()
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}
	stagingNames := make([]string, 0, len(u.Parts))
	for _, p := range u.Parts {
		stagingNames = append(stagingNames, p.StagingName)
	}
	delete(h.uploads, uploadID)
	h.mu.Unlock()
	for _, stagingName := range stagingNames {
		_, _ = h.store.DeleteObject(r.Context(), gcsstore.DeleteObjectInput{Bucket: bucket, Name: stagingName, HardDelete: true})
	}
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleListParts(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	h.mu.Lock()
	u, ok := h.uploads[uploadID]
	if !ok || u.Bucket != bucket || u.Key != key {
		h.mu.Unlock()
		h.writeS3Err(w, r, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", bucket, key)
		return
	}
	storageClass := u.StorageClass
	parts := make([]s3PartXML, 0, len(u.Parts))
	for _, p := range u.Parts {
		parts = append(parts, s3PartXML{
			PartNumber:   p.PartNumber,
			LastModified: p.Updated.UTC().Format(time.RFC3339),
			ETag:         p.ETag,
			Size:         p.Size,
		})
	}
	h.mu.Unlock()
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	h.writeXMLOK(w, http.StatusOK, listPartsResult{
		Xmlns:        s3XMLNS,
		Bucket:       bucket,
		Key:          key,
		UploadId:     uploadID,
		StorageClass: storageClass,
		MaxParts:     1000,
		Parts:        parts,
	})
}

func (h *Handler) handleObjectTagging(w http.ResponseWriter, r *http.Request, bucket, key, verID string) {
	ctx := r.Context()
	switch r.Method {
	case http.MethodPut:
		raw, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
		if err != nil {
			h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Failed to read Tagging XML.", bucket, key)
			return
		}
		var tx taggingXML
		if err := xml.Unmarshal(raw, &tx); err != nil {
			h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed Tagging XML.", bucket, key)
			return
		}
		tags := make(map[string]string, len(tx.TagSet.Tag))
		for _, t := range tx.TagSet.Tag {
			tags[t.Key] = t.Value
		}
		meta, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
			Bucket:      bucket,
			Name:        key,
			VersionID:   verID,
			ReplaceTags: true,
			Tags:        tags,
		})
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		if meta.VersionID != "" {
			w.Header().Set("X-Amz-Version-Id", meta.VersionID)
		}
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		meta, err := h.store.HeadObject(ctx, bucket, key, verID)
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		if meta.VersionID != "" {
			w.Header().Set("X-Amz-Version-Id", meta.VersionID)
		}
		h.writeXMLOK(w, http.StatusOK, buildTaggingXML(meta.Tags))

	case http.MethodDelete:
		meta, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
			Bucket:      bucket,
			Name:        key,
			VersionID:   verID,
			ReplaceTags: true,
			Tags:        nil,
		})
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		if meta.VersionID != "" {
			w.Header().Set("X-Amz-Version-Id", meta.VersionID)
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (h *Handler) handleObjectRetention(w http.ResponseWriter, r *http.Request, bucket, key, verID string) {
	ctx := r.Context()
	if r.Method == http.MethodGet {
		meta, err := h.store.HeadObject(ctx, bucket, key, verID)
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		if meta.Retention == nil {
			h.writeS3Err(w, r, http.StatusNotFound, "ObjectLockConfigurationNotFoundError", "Object does not have retention configuration.", bucket, key)
			return
		}
		h.writeXMLOK(w, http.StatusOK, objectRetentionXML{
			Xmlns:           s3XMLNS,
			Mode:            string(meta.Retention.Mode),
			RetainUntilDate: meta.Retention.RetainUntil.UTC().Format(time.RFC3339),
		})
		return
	}
	raw, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	var rx objectRetentionXML
	if err := xml.Unmarshal(raw, &rx); err != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed Retention XML.", bucket, key)
		return
	}
	var ret *gcsstore.ObjectRetention
	clearRet := false
	if rx.Mode == "" && rx.RetainUntilDate == "" {
		clearRet = true
	} else {
		mode := gcsstore.RetentionMode(strings.ToUpper(strings.TrimSpace(rx.Mode)))
		if mode != gcsstore.RetentionGovernance && mode != gcsstore.RetentionCompliance {
			h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Invalid Object Lock mode.", bucket, key)
			return
		}
		until, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rx.RetainUntilDate))
		if err != nil {
			h.writeS3Err(w, r, http.StatusBadRequest, "InvalidArgument", "Invalid RetainUntilDate.", bucket, key)
			return
		}
		ret = &gcsstore.ObjectRetention{Mode: mode, RetainUntil: until}
	}
	bypass := strings.EqualFold(r.Header.Get("x-amz-bypass-governance-retention"), "true")
	if _, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
		Bucket:           bucket,
		Name:             key,
		VersionID:        verID,
		Retention:        ret,
		ClearRetention:   clearRet,
		BypassGovernance: bypass,
	}); err != nil {
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleObjectLegalHold(w http.ResponseWriter, r *http.Request, bucket, key, verID string) {
	ctx := r.Context()
	if r.Method == http.MethodGet {
		meta, err := h.store.HeadObject(ctx, bucket, key, verID)
		if err != nil {
			h.writeStoreErr(w, r, bucket, key, err)
			return
		}
		st := "OFF"
		if meta.LegalHold {
			st = "ON"
		}
		h.writeXMLOK(w, http.StatusOK, objectLegalHoldXML{Xmlns: s3XMLNS, Status: st})
		return
	}
	raw, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	var lh objectLegalHoldXML
	if err := xml.Unmarshal(raw, &lh); err != nil {
		h.writeS3Err(w, r, http.StatusBadRequest, "MalformedXML", "Malformed LegalHold XML.", bucket, key)
		return
	}
	on := strings.EqualFold(strings.TrimSpace(lh.Status), "ON")
	if _, err := h.store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
		Bucket:    bucket,
		Name:      key,
		VersionID: verID,
		LegalHold: &on,
	}); err != nil {
		h.writeStoreErr(w, r, bucket, key, err)
		return
	}
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) writeXMLOK(w http.ResponseWriter, status int, payload any) {
	raw, err := xml.Marshal(payload)
	if err != nil {
		h.writeS3Err(w, nil, http.StatusInternalServerError, "InternalError", err.Error(), "", "")
		return
	}
	full := append([]byte(xml.Header), raw...)
	protocol.SetS3CommonHeaders(w.Header(), "", "")
	w.Header().Set("Content-Type", protocol.ContentTypeS3XML)
	w.Header().Set("Content-Length", strconv.Itoa(len(full)))
	w.WriteHeader(status)
	_, _ = w.Write(full)
}

func (h *Handler) checkACLGrant(ctx context.Context, w http.ResponseWriter, r *http.Request, op, bucket, key string, isSubresourceACL bool) bool {
	if !h.ublaEnabled {
		return true
	}
	acl := strings.TrimSpace(r.Header.Get("x-amz-acl"))
	nonUniform := acl != "" && !strings.EqualFold(acl, "private") && !strings.EqualFold(acl, "bucket-owner-full-control")
	if !isSubresourceACL && !nonUniform {
		return true
	}
	var msg string
	if isSubresourceACL {
		msg = fmt.Sprintf("The bucket %q does not allow ACLs (%s rejected; Uniform Bucket-Level Access enforced)", bucket, op)
	} else {
		msg = fmt.Sprintf("The bucket %q does not allow ACLs (x-amz-acl=%q rejected; Uniform Bucket-Level Access enforced)", bucket, acl)
	}
	err := h.semantics.Check(ctx, semantics.GuardS3NonUniformACLGrant, op, msg, &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "AccessControlListNotSupported",
		HTTPStatus: http.StatusBadRequest,
		BucketName: bucket,
		Key:        key,
		Message:    msg,
	})
	if err != nil {
		h.writeDomainS3Err(w, r, errmap.FromError(err), bucket, key)
		return false
	}
	return true
}

func (h *Handler) writeDomainS3Err(w http.ResponseWriter, r *http.Request, de *errmap.DomainError, bucket, key string) {
	if de == nil {
		h.writeS3ErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "An internal error occurred.", bucket, key, errmap.OriginBridgeInternal)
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
		code = "InvalidRequest"
	}
	h.writeS3ErrOrigin(w, r, status, code, de.Message, bucket, key, origin)
}

func (h *Handler) writeS3Err(w http.ResponseWriter, r *http.Request, status int, code, msg, bucket, key string) {
	origin := errmap.ErrorOrigin(w.Header().Get(errmap.HeaderBridgeErrorOrigin))
	if origin == "" {
		origin = errmap.StatusFallbackOrigin(status)
	}
	h.writeS3ErrOrigin(w, r, status, code, msg, bucket, key, origin)
}

func (h *Handler) writeS3ErrOrigin(w http.ResponseWriter, r *http.Request, status int, code, msg, bucket, key string, origin errmap.ErrorOrigin) {
	errmap.SetOriginHeader(w.Header(), origin)
	headOnly := r != nil && r.Method == http.MethodHead
	_ = protocol.WriteS3ErrorXML(w, status, protocol.S3ErrorEnvelope{
		Code:       code,
		Message:    msg,
		BucketName: bucket,
		Key:        key,
	}, headOnly)
}

func (h *Handler) writeBodyDecodeErr(w http.ResponseWriter, r *http.Request, bucket, key string, err error) {
	switch {
	case errors.Is(err, auth.ErrSignatureDoesNotMatch), errors.Is(err, auth.ErrInvalidClientTokenId), errors.Is(err, auth.ErrExpiredToken):
		h.writeS3ErrOrigin(w, r, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", bucket, key, errmap.OriginBridgeAuth)
	case errors.Is(err, protocol.ErrChecksumMismatch):
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "BadDigest", err.Error(), bucket, key, errmap.OriginBridgeValidation)
	case errors.Is(err, protocol.ErrDecodedLengthMismatch), errors.Is(err, protocol.ErrInvalidAWSChunked), errors.Is(err, protocol.ErrMissingExpectedTrailer):
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, key, errmap.OriginBridgeValidation)
	default:
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, key, errmap.OriginBridgeValidation)
	}
}

func (h *Handler) writePutErr(w http.ResponseWriter, r *http.Request, bucket, key string, err error) {
	switch {
	case errors.Is(err, auth.ErrSignatureDoesNotMatch), errors.Is(err, protocol.ErrChunkSignatureRequired):
		h.writeS3ErrOrigin(w, r, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", bucket, key, errmap.OriginBridgeAuth)
	case errors.Is(err, gcsstore.ErrBadDigest), errors.Is(err, protocol.ErrChecksumMismatch):
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "BadDigest", "The Content-MD5 or checksum value you specified did not match what we received.", bucket, key, errmap.OriginBridgeValidation)
	case errors.Is(err, protocol.ErrDecodedLengthMismatch), errors.Is(err, protocol.ErrInvalidAWSChunked), errors.Is(err, protocol.ErrMissingExpectedTrailer):
		h.writeS3ErrOrigin(w, r, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, key, errmap.OriginBridgeValidation)
	default:
		h.writeStoreErr(w, r, bucket, key, err)
	}
}

func (h *Handler) writeStoreErr(w http.ResponseWriter, r *http.Request, bucket, key string, err error) {
	var method, path string
	if r != nil {
		method = r.Method
		if r.URL != nil {
			path = r.URL.Path
		}
	}
	switch {
	case errors.Is(err, gcsstore.ErrBucketNotFound):
		h.writeS3ErrOrigin(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist.", bucket, key, errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrBucketAlreadyExists):
		h.writeS3ErrOrigin(w, r, http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.", bucket, key, errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrBucketNotEmpty):
		h.writeS3ErrOrigin(w, r, http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty.", bucket, key, errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrObjectNotFound):
		h.writeS3ErrOrigin(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", bucket, key, errmap.OriginGCPBackend)
	case errors.Is(err, gcsstore.ErrPreconditionFailed):
		h.writeS3ErrOrigin(w, r, http.StatusPreconditionFailed, "PreconditionFailed", "At least one pre-condition you specified did not hold.", bucket, key, errmap.OriginBridgeValidation)
	case errors.Is(err, gcsstore.ErrNotModified):
		protocol.SetS3CommonHeaders(w.Header(), "", "")
		w.WriteHeader(http.StatusNotModified)
	case errors.Is(err, gcsstore.ErrAccessDenied):
		slog.Warn("s3adv: upstream storage access denied", "bucket", bucket, "key", key, "method", method, "path", path, "error", err)
		h.writeS3ErrOrigin(w, r, http.StatusForbidden, "AccessDenied", "Access Denied", bucket, key, errmap.OriginGCPIAM)
	case errors.Is(err, gcsstore.ErrInvalidRange):
		var re *gcsstore.RangeError
		if errors.As(err, &re) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", re.TotalSize))
		} else if r != nil {
			if meta, herr := h.store.HeadObject(r.Context(), bucket, key, r.URL.Query().Get("versionId")); herr == nil {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			}
		}
		h.writeS3ErrOrigin(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable.", bucket, key, errmap.OriginBridgeValidation)
	case errors.Is(err, gcsstore.ErrTooManyRequests):
		w.Header().Set("Retry-After", "2")
		h.writeS3ErrOrigin(w, r, http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.", bucket, key, errmap.OriginGCPQuota)
	default:
		slog.Warn("s3adv: internal storage error", "bucket", bucket, "key", key, "method", method, "path", path, "error", err)
		h.writeS3ErrOrigin(w, r, http.StatusInternalServerError, "InternalError", "An internal storage error occurred.", bucket, key, errmap.OriginBridgeInternal)
	}
}

func buildTaggingXML(tags map[string]string) taggingXML {
	tx := taggingXML{Xmlns: s3XMLNS}
	if len(tags) > 0 {
		keys := make([]string, 0, len(tags))
		for k := range tags {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			tx.TagSet.Tag = append(tx.TagSet.Tag, tagXML{Key: k, Value: tags[k]})
		}
	}
	return tx
}

func extractS3Metadata(hdr http.Header) map[string]string {
	out := map[string]string{}
	for k, vs := range hdr {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-meta-") && len(vs) > 0 {
			name := lower[len("x-amz-meta-"):]
			if name != "" {
				out[name] = vs[0]
			}
		}
	}
	return out
}

func parseS3TagsHeader(raw string) map[string]string {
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

func parseS3RetentionHeaders(hdr http.Header) (*gcsstore.ObjectRetention, error) {
	mode := strings.ToUpper(strings.TrimSpace(hdr.Get("x-amz-object-lock-mode")))
	untilStr := strings.TrimSpace(hdr.Get("x-amz-object-lock-retain-until-date"))
	if mode == "" && untilStr == "" {
		return nil, nil
	}
	rm := gcsstore.RetentionMode(mode)
	if rm != gcsstore.RetentionGovernance && rm != gcsstore.RetentionCompliance {
		return nil, fmt.Errorf("invalid x-amz-object-lock-mode %q", mode)
	}
	until, err := time.Parse(time.RFC3339Nano, untilStr)
	if err != nil {
		return nil, fmt.Errorf("invalid x-amz-object-lock-retain-until-date")
	}
	return &gcsstore.ObjectRetention{Mode: rm, RetainUntil: until}, nil
}

func parseS3Range(hdr string) (start, end int64, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(strings.ToLower(hdr), "bytes=") {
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

func parseCopySource(raw string) (bucket, key, verID string, ok bool) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", "", "", false
	}
	if qIdx := strings.IndexByte(cleaned, '?'); qIdx >= 0 {
		rawQuery := cleaned[qIdx+1:]
		cleaned = cleaned[:qIdx]
		if q, err := url.ParseQuery(rawQuery); err == nil {
			verID = q.Get("versionId")
		}
	}
	if idx := strings.Index(cleaned, "://"); idx >= 0 {
		rest := cleaned[idx+3:]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			cleaned = rest[slash:]
		} else {
			return "", "", "", false
		}
	}
	cleaned = strings.TrimPrefix(cleaned, "/")
	b, k, found := strings.Cut(cleaned, "/")
	if !found || b == "" || k == "" {
		return "", "", "", false
	}
	if unesc, err := url.PathUnescape(b); err == nil {
		b = unesc
	}
	if unesc, err := url.PathUnescape(k); err == nil {
		k = unesc
	}
	return b, k, verID, true
}

func inferChecksumAlgorithm(hdr http.Header) string {
	switch {
	case hdr.Get("x-amz-checksum-crc32") != "":
		return "CRC32"
	case hdr.Get("x-amz-checksum-crc32c") != "":
		return "CRC32C"
	case hdr.Get("x-amz-checksum-crc64nvme") != "":
		return "CRC64NVME"
	case hdr.Get("x-amz-checksum-sha1") != "":
		return "SHA1"
	case hdr.Get("x-amz-checksum-sha256") != "":
		return "SHA256"
	default:
		return "CRC32"
	}
}

func stampS3ChecksumHeaders(h http.Header, sums gcsstore.Checksums, algo string, emitType bool) {
	stamped := false
	switch strings.ToUpper(algo) {
	case "CRC32":
		if sums.CRC32Base64 != "" {
			h.Set("X-Amz-Checksum-Crc32", sums.CRC32Base64)
			stamped = true
		}
	case "CRC32C":
		if sums.CRC32CBase64 != "" {
			h.Set("X-Amz-Checksum-Crc32c", sums.CRC32CBase64)
			stamped = true
		}
	case "CRC64NVME":
		if sums.CRC64NVMEBase64 != "" {
			h.Set("X-Amz-Checksum-Crc64nvme", sums.CRC64NVMEBase64)
			stamped = true
		}
	case "SHA1":
		if sums.SHA1Base64 != "" {
			h.Set("X-Amz-Checksum-Sha1", sums.SHA1Base64)
			stamped = true
		}
	case "SHA256":
		if sums.SHA256Base64 != "" {
			h.Set("X-Amz-Checksum-Sha256", sums.SHA256Base64)
			stamped = true
		}
	default:
		if sums.CRC32Base64 != "" {
			h.Set("X-Amz-Checksum-Crc32", sums.CRC32Base64)
			stamped = true
		}
		if sums.CRC32CBase64 != "" {
			h.Set("X-Amz-Checksum-Crc32c", sums.CRC32CBase64)
			stamped = true
		}
		if sums.CRC64NVMEBase64 != "" {
			h.Set("X-Amz-Checksum-Crc64nvme", sums.CRC64NVMEBase64)
			stamped = true
		}
		if sums.SHA1Base64 != "" {
			h.Set("X-Amz-Checksum-Sha1", sums.SHA1Base64)
			stamped = true
		}
		if sums.SHA256Base64 != "" {
			h.Set("X-Amz-Checksum-Sha256", sums.SHA256Base64)
			stamped = true
		}
	}
	if stamped || emitType {
		h.Set("X-Amz-Checksum-Type", "FULL_OBJECT")
	}
}

func s3ToGCSStorageClass(raw string) (gcsSC, s3SC string) {
	sc := strings.ToUpper(strings.TrimSpace(raw))
	switch sc {
	case "", "STANDARD":
		return "STANDARD", ""
	case "REDUCED_REDUNDANCY", "INTELLIGENT_TIERING", "EXPRESS_ONEZONE":
		return "STANDARD", sc
	case "STANDARD_IA", "ONEZONE_IA":
		return "NEARLINE", sc
	case "GLACIER_IR":
		return "COLDLINE", sc
	case "GLACIER", "DEEP_ARCHIVE":
		return "ARCHIVE", sc
	case "MULTI_REGIONAL", "REGIONAL", "NEARLINE", "COLDLINE", "ARCHIVE", "DURABLE_REDUCED_AVAILABILITY":
		return sc, ""
	default:
		return "STANDARD", ""
	}
}

func gcsStorageClassToS3(meta gcsstore.ObjectMetadata) string {
	if s3sc := strings.TrimSpace(meta.S3StorageClass); s3sc != "" {
		return s3sc
	}
	switch strings.ToUpper(strings.TrimSpace(meta.StorageClass)) {
	case "NEARLINE":
		return "STANDARD_IA"
	case "COLDLINE":
		return "GLACIER_IR"
	case "ARCHIVE":
		return "DEEP_ARCHIVE"
	default:
		return "STANDARD"
	}
}
