package emulators

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var gcsCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

type gcsBucketRecord struct {
	Name        string            `json:"name"`
	TimeCreated string            `json:"timeCreated"`
	Labels      map[string]string `json:"labels,omitempty"`
	Versioning  *struct {
		Enabled bool `json:"enabled"`
	} `json:"versioning,omitempty"`

	objects map[string][]*gcsObjectVersion
}

type gcsObjectVersion struct {
	Bucket         string
	Name           string
	Generation     int64
	Metageneration int64
	ContentType    string
	StorageClass   string
	TimeCreated    time.Time
	Updated        time.Time
	Metadata       map[string]string
	Data           []byte
	MD5Base64      string
	CRC32CBase64   string
	ETag           string
}

type gcsObjectWire struct {
	Kind           string            `json:"kind,omitempty"`
	Bucket         string            `json:"bucket"`
	Name           string            `json:"name"`
	Generation     string            `json:"generation"`
	Metageneration string            `json:"metageneration"`
	Size           string            `json:"size"`
	ContentType    string            `json:"contentType,omitempty"`
	Md5Hash        string            `json:"md5Hash,omitempty"`
	Crc32c         string            `json:"crc32c,omitempty"`
	Etag           string            `json:"etag,omitempty"`
	StorageClass   string            `json:"storageClass,omitempty"`
	TimeCreated    string            `json:"timeCreated,omitempty"`
	Updated        string            `json:"updated,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
}

func (v *gcsObjectVersion) wire() gcsObjectWire {
	return gcsObjectWire{
		Kind:           "storage#object",
		Bucket:         v.Bucket,
		Name:           v.Name,
		Generation:     strconv.FormatInt(v.Generation, 10),
		Metageneration: strconv.FormatInt(v.Metageneration, 10),
		Size:           strconv.Itoa(len(v.Data)),
		ContentType:    v.ContentType,
		Md5Hash:        v.MD5Base64,
		Crc32c:         v.CRC32CBase64,
		Etag:           v.ETag,
		StorageClass:   v.StorageClass,
		TimeCreated:    v.TimeCreated.UTC().Format(time.RFC3339Nano),
		Updated:        v.Updated.UTC().Format(time.RFC3339Nano),
		Metadata:       maps.Clone(v.Metadata),
	}
}

// GCSEmulator provides an in-memory stateful GCS JSON API v1 HTTP server.
type GCSEmulator struct {
	mu      sync.RWMutex
	buckets map[string]*gcsBucketRecord
	genSeq  atomic.Int64
}

// NewGCSEmulator creates a new stateful GCS JSON API v1 emulator.
func NewGCSEmulator() *GCSEmulator {
	return &GCSEmulator{
		buckets: make(map[string]*gcsBucketRecord),
	}
}

// Handler returns the HTTP handler for GCS JSON API v1.
func (g *GCSEmulator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/upload/storage/v1/", g.handleUpload)
	mux.HandleFunc("/storage/v1/", g.handleStorage)
	return mux
}

func (g *GCSEmulator) handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Expected POST")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/upload/storage/v1/")
	parts := strings.Split(escaped, "/")
	// Expect b/{bucket}/o
	if len(parts) != 3 || parts[0] != "b" || parts[2] != "o" {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown GCS upload path")
		return
	}
	bucket, err := url.PathUnescape(parts[1])
	if err != nil || bucket == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid bucket name")
		return
	}

	q := r.URL.Query()
	var (
		hasIfGenMatch  bool
		ifGenMatch     int64
		hasIfMetaMatch bool
		ifMetaMatch    int64
	)
	if q.Has("ifGenerationMatch") {
		hasIfGenMatch = true
		ifGenMatch, err = strconv.ParseInt(strings.TrimSpace(q.Get("ifGenerationMatch")), 10, 64)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid ifGenerationMatch")
			return
		}
	}
	if q.Has("ifMetagenerationMatch") {
		hasIfMetaMatch = true
		ifMetaMatch, err = strconv.ParseInt(strings.TrimSpace(q.Get("ifMetagenerationMatch")), 10, 64)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid ifMetagenerationMatch")
			return
		}
	}

	uploadType := strings.ToLower(strings.TrimSpace(q.Get("uploadType")))
	rawCT := strings.TrimSpace(r.Header.Get("Content-Type"))
	mediaType, ctParams, ctErr := mime.ParseMediaType(rawCT)
	isMultipart := uploadType == "multipart" || (ctErr == nil && strings.HasPrefix(strings.ToLower(mediaType), "multipart/"))

	var (
		objName string
		ct      string
		sc      string
		objMeta map[string]string
		data    []byte
	)
	if isMultipart {
		boundary := strings.TrimSpace(ctParams["boundary"])
		if ctErr != nil || !strings.HasPrefix(strings.ToLower(mediaType), "multipart/") || boundary == "" {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Multipart upload requires multipart/related Content-Type with boundary")
			return
		}
		mr := multipart.NewReader(r.Body, boundary)

		p1, err := mr.NextPart()
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read multipart metadata part")
			return
		}
		var metaReq struct {
			Name         string            `json:"name"`
			ContentType  string            `json:"contentType"`
			StorageClass string            `json:"storageClass"`
			Metadata     map[string]string `json:"metadata"`
		}
		decErr := json.NewDecoder(p1).Decode(&metaReq)
		_ = p1.Close()
		if decErr != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid JSON in multipart metadata part")
			return
		}

		p2, err := mr.NextPart()
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read multipart media part")
			return
		}
		part2CT := strings.TrimSpace(p2.Header.Get("Content-Type"))
		data, err = io.ReadAll(p2)
		_ = p2.Close()
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read multipart media bytes")
			return
		}

		objName = metaReq.Name
		if objName == "" {
			objName = q.Get("name")
		}
		if objName == "" {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Object name is required")
			return
		}
		ct = strings.TrimSpace(metaReq.ContentType)
		if ct == "" {
			ct = part2CT
		}
		if ct == "" {
			ct = "application/octet-stream"
		}
		sc = strings.TrimSpace(metaReq.StorageClass)
		if sc == "" {
			sc = "STANDARD"
		} else if !isValidGCSStorageClass(sc) {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("Invalid storageClass %q", sc))
			return
		}
		if len(metaReq.Metadata) > 0 {
			objMeta = maps.Clone(metaReq.Metadata)
		}
	} else {
		objName = q.Get("name")
		if objName == "" {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Object name query parameter is required")
			return
		}
		data, err = io.ReadAll(r.Body)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read upload body")
			return
		}
		ct = rawCT
		if ct == "" {
			ct = "application/octet-stream"
		}
		sc = "STANDARD"
	}

	g.mu.Lock()
	bkt, ok := g.buckets[bucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	if hasIfGenMatch || hasIfMetaMatch {
		curVer := findObjectVersion(bkt.objects[objName], "")
		if hasIfGenMatch {
			if ifGenMatch == 0 {
				if curVer != nil {
					g.mu.Unlock()
					writeJSONError(w, http.StatusPreconditionFailed, "FAILED_PRECONDITION", "Precondition failed: object already exists")
					return
				}
			} else if curVer == nil || curVer.Generation != ifGenMatch {
				g.mu.Unlock()
				writeJSONError(w, http.StatusPreconditionFailed, "FAILED_PRECONDITION", "Precondition failed: generation mismatch")
				return
			}
		}
		if hasIfMetaMatch {
			if curVer == nil || curVer.Metageneration != ifMetaMatch {
				g.mu.Unlock()
				writeJSONError(w, http.StatusPreconditionFailed, "FAILED_PRECONDITION", "Precondition failed: metageneration mismatch")
				return
			}
		}
	}
	ver := g.buildObjectVersion(bucket, objName, ct, sc, objMeta, data)
	bkt.objects[objName] = append(bkt.objects[objName], ver)
	wireObj := ver.wire()
	g.mu.Unlock()

	writeGCSJSON(w, http.StatusOK, wireObj)
}

func (g *GCSEmulator) handleStorage(w http.ResponseWriter, r *http.Request) {
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/storage/v1/")
	if escaped == "b" {
		switch r.Method {
		case http.MethodGet:
			g.handleListBuckets(w)
		case http.MethodPost:
			g.handleCreateBucket(w, r)
		default:
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Unsupported method on /storage/v1/b")
		}
		return
	}

	parts := strings.Split(escaped, "/")
	if len(parts) < 2 || parts[0] != "b" {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown GCS path")
		return
	}
	bucket, err := url.PathUnescape(parts[1])
	if err != nil || bucket == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid bucket")
		return
	}

	// /storage/v1/b/{bucket}
	if len(parts) == 2 {
		switch r.Method {
		case http.MethodGet:
			g.handleGetBucket(w, bucket)
		case http.MethodDelete:
			g.handleDeleteBucket(w, bucket)
		default:
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Unsupported method on bucket")
		}
		return
	}

	if parts[2] != "o" {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown bucket subresource")
		return
	}

	// /storage/v1/b/{bucket}/o
	if len(parts) == 3 {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Expected GET for object list")
			return
		}
		g.handleListObjects(w, r, bucket)
		return
	}

	// /storage/v1/b/{srcB}/o/{srcO}/rewriteTo/b/{dstB}/o/{dstO}
	for rwIdx := 4; rwIdx+4 < len(parts); rwIdx++ {
		if parts[rwIdx] == "rewriteTo" && parts[rwIdx+1] == "b" && parts[rwIdx+3] == "o" {
			if r.Method != http.MethodPost {
				writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Expected POST for rewrite")
				return
			}
			srcObj, err := url.PathUnescape(strings.Join(parts[3:rwIdx], "/"))
			if err != nil || srcObj == "" {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid source object name")
				return
			}
			dstBucket, err := url.PathUnescape(parts[rwIdx+2])
			if err != nil || dstBucket == "" {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid destination bucket")
				return
			}
			dstObj, err := url.PathUnescape(strings.Join(parts[rwIdx+4:], "/"))
			if err != nil || dstObj == "" {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid destination object name")
				return
			}
			g.handleRewriteObject(w, r, bucket, srcObj, dstBucket, dstObj)
			return
		}
	}

	// /storage/v1/b/{bucket}/o/{object}/compose
	if len(parts) >= 5 && parts[len(parts)-1] == "compose" {
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Expected POST for compose")
			return
		}
		objRaw := strings.Join(parts[3:len(parts)-1], "/")
		destName, err := url.PathUnescape(objRaw)
		if err != nil || destName == "" {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid destination object name")
			return
		}
		g.handleComposeObject(w, r, bucket, destName)
		return
	}

	// /storage/v1/b/{bucket}/o/{object}
	objRaw := strings.Join(parts[3:], "/")
	objName, err := url.PathUnescape(objRaw)
	if err != nil || objName == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid object name")
		return
	}
	switch r.Method {
	case http.MethodGet:
		g.handleGetObject(w, r, bucket, objName)
	case http.MethodPatch, http.MethodPut:
		g.handlePatchObject(w, r, bucket, objName)
	case http.MethodDelete:
		g.handleDeleteObject(w, r, bucket, objName)
	default:
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Unsupported method on object")
	}
}

func (g *GCSEmulator) handleListBuckets(w http.ResponseWriter) {
	g.mu.RLock()
	names := make([]string, 0, len(g.buckets))
	for k := range g.buckets {
		names = append(names, k)
	}
	sort.Strings(names)
	items := make([]map[string]any, 0, len(names))
	for _, name := range names {
		b := g.buckets[name]
		items = append(items, map[string]any{
			"kind":        "storage#bucket",
			"name":        b.Name,
			"timeCreated": b.TimeCreated,
			"labels":      maps.Clone(b.Labels),
		})
	}
	g.mu.RUnlock()
	writeGCSJSON(w, http.StatusOK, map[string]any{
		"kind":  "storage#buckets",
		"items": items,
	})
}

func (g *GCSEmulator) handleCreateBucket(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Name) == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Bucket name is required")
		return
	}
	name := strings.TrimSpace(req.Name)
	g.mu.Lock()
	if _, exists := g.buckets[name]; exists {
		g.mu.Unlock()
		writeJSONError(w, http.StatusConflict, "ALREADY_EXISTS", "Bucket already exists")
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	b := &gcsBucketRecord{
		Name:        name,
		TimeCreated: now,
		Labels:      maps.Clone(req.Labels),
		objects:     make(map[string][]*gcsObjectVersion),
	}
	g.buckets[name] = b
	resp := map[string]any{
		"kind":        "storage#bucket",
		"name":        b.Name,
		"timeCreated": b.TimeCreated,
		"labels":      maps.Clone(b.Labels),
	}
	g.mu.Unlock()

	writeGCSJSON(w, http.StatusOK, resp)
}

func (g *GCSEmulator) handleGetBucket(w http.ResponseWriter, bucket string) {
	g.mu.RLock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.RUnlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	resp := map[string]any{
		"kind":        "storage#bucket",
		"name":        b.Name,
		"timeCreated": b.TimeCreated,
		"labels":      maps.Clone(b.Labels),
	}
	g.mu.RUnlock()
	writeGCSJSON(w, http.StatusOK, resp)
}

func (g *GCSEmulator) handleDeleteBucket(w http.ResponseWriter, bucket string) {
	g.mu.Lock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	for _, vers := range b.objects {
		if len(vers) > 0 {
			g.mu.Unlock()
			writeJSONError(w, http.StatusConflict, "FAILED_PRECONDITION", "Bucket is not empty")
			return
		}
	}
	delete(g.buckets, bucket)
	g.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (g *GCSEmulator) handleGetObject(w http.ResponseWriter, r *http.Request, bucket, objName string) {
	genFilter := strings.TrimSpace(r.URL.Query().Get("generation"))

	g.mu.RLock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.RUnlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	ver := findObjectVersion(b.objects[objName], genFilter)
	if ver == nil {
		g.mu.RUnlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Object not found")
		return
	}
	wireObj := ver.wire()
	data := bytes.Clone(ver.Data)
	ct := ver.ContentType
	etag := ver.ETag
	g.mu.RUnlock()

	if r.URL.Query().Get("alt") != "media" {
		writeGCSJSON(w, http.StatusOK, wireObj)
		return
	}

	if ct == "" {
		ct = "application/octet-stream"
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Accept-Ranges", "bytes")

	rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHdr != "" {
		start, end, ok := parseByteRange(rangeHdr, int64(len(data)))
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(data)))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (g *GCSEmulator) handlePatchObject(w http.ResponseWriter, r *http.Request, bucket, objName string) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read JSON patch")
		return
	}
	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &rawTop); err != nil || rawTop == nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid JSON patch")
		return
	}

	isPut := r.Method == http.MethodPut
	var putSC string
	if scRaw, hasSC := rawTop["storageClass"]; hasSC && !bytes.Equal(bytes.TrimSpace(scRaw), []byte("null")) {
		if !isPut {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "storageClass is immutable on Objects: patch")
			return
		}
		if err := json.Unmarshal(scRaw, &putSC); err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid storageClass")
			return
		}
		if putSC != "" && !isValidGCSStorageClass(putSC) {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("Invalid storageClass %q", putSC))
			return
		}
	}

	var hasCT, clearCT bool
	var nextCT string
	if ctRaw, ok := rawTop["contentType"]; ok {
		hasCT = true
		if bytes.Equal(bytes.TrimSpace(ctRaw), []byte("null")) {
			clearCT = true
		} else if err := json.Unmarshal(ctRaw, &nextCT); err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid contentType")
			return
		}
	}

	var hasMeta, clearMeta bool
	var metaPatch map[string]*string
	if metaRaw, ok := rawTop["metadata"]; ok {
		hasMeta = true
		if bytes.Equal(bytes.TrimSpace(metaRaw), []byte("null")) {
			clearMeta = true
		} else if err := json.Unmarshal(metaRaw, &metaPatch); err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid metadata")
			return
		}
	}

	g.mu.Lock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	ver := findObjectVersion(b.objects[objName], strings.TrimSpace(r.URL.Query().Get("generation")))
	if ver == nil {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Object not found")
		return
	}
	if isPut && putSC != "" && putSC != ver.StorageClass {
		g.mu.Unlock()
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "storageClass cannot be changed on Objects: update")
		return
	}
	if hasCT {
		if clearCT {
			ver.ContentType = ""
		} else if nextCT != "" {
			ver.ContentType = nextCT
		}
	}
	if hasMeta {
		if clearMeta {
			ver.Metadata = nil
		} else if isPut {
			next := make(map[string]string, len(metaPatch))
			for k, v := range metaPatch {
				if v != nil {
					next[k] = *v
				}
			}
			if len(next) == 0 {
				ver.Metadata = nil
			} else {
				ver.Metadata = next
			}
		} else {
			for k, v := range metaPatch {
				if v == nil {
					delete(ver.Metadata, k)
				} else {
					if ver.Metadata == nil {
						ver.Metadata = make(map[string]string)
					}
					ver.Metadata[k] = *v
				}
			}
		}
	} else if isPut {
		ver.Metadata = nil
	}
	ver.Metageneration++
	ver.Updated = time.Now().UTC()
	wireObj := ver.wire()
	g.mu.Unlock()

	writeGCSJSON(w, http.StatusOK, wireObj)
}

func (g *GCSEmulator) handleRewriteObject(w http.ResponseWriter, r *http.Request, srcBucket, srcObj, dstBucket, dstObj string) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Failed to read rewrite request")
		return
	}
	var reqCT, reqSC string
	var hasMeta, clearMeta bool
	var reqMeta map[string]*string
	if len(bytes.TrimSpace(rawBody)) > 0 {
		var rawTop map[string]json.RawMessage
		if err := json.Unmarshal(rawBody, &rawTop); err != nil || rawTop == nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid JSON rewrite body")
			return
		}
		if ctRaw, ok := rawTop["contentType"]; ok && !bytes.Equal(bytes.TrimSpace(ctRaw), []byte("null")) {
			if err := json.Unmarshal(ctRaw, &reqCT); err != nil {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid contentType")
				return
			}
		}
		if scRaw, ok := rawTop["storageClass"]; ok && !bytes.Equal(bytes.TrimSpace(scRaw), []byte("null")) {
			if err := json.Unmarshal(scRaw, &reqSC); err != nil {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid storageClass")
				return
			}
			if reqSC != "" && !isValidGCSStorageClass(reqSC) {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("Invalid storageClass %q", reqSC))
				return
			}
		}
		if metaRaw, ok := rawTop["metadata"]; ok {
			hasMeta = true
			if bytes.Equal(bytes.TrimSpace(metaRaw), []byte("null")) {
				clearMeta = true
			} else if err := json.Unmarshal(metaRaw, &reqMeta); err != nil {
				writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid metadata")
				return
			}
		}
	}

	g.mu.Lock()
	srcBkt, ok := g.buckets[srcBucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Source bucket not found")
		return
	}
	srcVer := findObjectVersion(srcBkt.objects[srcObj], strings.TrimSpace(r.URL.Query().Get("sourceGeneration")))
	if srcVer == nil {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Source object not found")
		return
	}
	dstBkt, ok := g.buckets[dstBucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Destination bucket not found")
		return
	}
	ct := srcVer.ContentType
	if reqCT != "" {
		ct = reqCT
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	sc := srcVer.StorageClass
	if reqSC != "" {
		sc = reqSC
	}
	if sc == "" {
		sc = "STANDARD"
	}
	var meta map[string]string
	if hasMeta {
		if !clearMeta {
			next := make(map[string]string, len(reqMeta))
			for k, v := range reqMeta {
				if v != nil {
					next[k] = *v
				}
			}
			if len(next) > 0 {
				meta = next
			}
		}
	} else {
		meta = maps.Clone(srcVer.Metadata)
	}
	ver := g.buildObjectVersion(dstBucket, dstObj, ct, sc, meta, srcVer.Data)
	dstBkt.objects[dstObj] = append(dstBkt.objects[dstObj], ver)
	wireObj := ver.wire()
	sizeStr := strconv.Itoa(len(ver.Data))
	g.mu.Unlock()

	writeGCSJSON(w, http.StatusOK, map[string]any{
		"kind":                "storage#rewriteResponse",
		"totalBytesRewritten": sizeStr,
		"objectSize":          sizeStr,
		"done":                true,
		"resource":            wireObj,
	})
}

func (g *GCSEmulator) handleDeleteObject(w http.ResponseWriter, r *http.Request, bucket, objName string) {
	genFilter := strings.TrimSpace(r.URL.Query().Get("generation"))

	g.mu.Lock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	vers := b.objects[objName]
	if len(vers) == 0 {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Object not found")
		return
	}
	if genFilter == "" {
		delete(b.objects, objName)
	} else {
		gen, err := strconv.ParseInt(genFilter, 10, 64)
		if err != nil {
			g.mu.Unlock()
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid generation")
			return
		}
		kept := make([]*gcsObjectVersion, 0, len(vers))
		removed := false
		for _, v := range vers {
			if v.Generation == gen {
				removed = true
				continue
			}
			kept = append(kept, v)
		}
		if !removed {
			g.mu.Unlock()
			writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Object generation not found")
			return
		}
		if len(kept) == 0 {
			delete(b.objects, objName)
		} else {
			b.objects[objName] = kept
		}
	}
	g.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (g *GCSEmulator) handleComposeObject(w http.ResponseWriter, r *http.Request, bucket, destName string) {
	q := r.URL.Query()
	var (
		hasIfGenMatch bool
		ifGenMatch    int64
	)
	if q.Has("ifGenerationMatch") {
		var err error
		hasIfGenMatch = true
		ifGenMatch, err = strconv.ParseInt(strings.TrimSpace(q.Get("ifGenerationMatch")), 10, 64)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid ifGenerationMatch")
			return
		}
	}

	var req struct {
		SourceObjects []struct {
			Name       string `json:"name"`
			Generation string `json:"generation"`
		} `json:"sourceObjects"`
		Destination struct {
			ContentType  string            `json:"contentType"`
			StorageClass string            `json:"storageClass"`
			Metadata     map[string]string `json:"metadata"`
		} `json:"destination"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.SourceObjects) == 0 {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "sourceObjects is required")
		return
	}

	g.mu.Lock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}
	var buf bytes.Buffer
	for _, src := range req.SourceObjects {
		v := findObjectVersion(b.objects[src.Name], src.Generation)
		if v == nil {
			g.mu.Unlock()
			writeJSONError(w, http.StatusNotFound, "NOT_FOUND", fmt.Sprintf("Source object %q not found", src.Name))
			return
		}
		buf.Write(v.Data)
	}
	ct := req.Destination.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	sc := strings.TrimSpace(req.Destination.StorageClass)
	if sc == "" {
		sc = "STANDARD"
	} else if !isValidGCSStorageClass(sc) {
		g.mu.Unlock()
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("Invalid storageClass %q", sc))
		return
	}
	if hasIfGenMatch {
		curVer := findObjectVersion(b.objects[destName], "")
		if ifGenMatch == 0 {
			if curVer != nil {
				g.mu.Unlock()
				writeJSONError(w, http.StatusPreconditionFailed, "FAILED_PRECONDITION", "Precondition failed: object already exists")
				return
			}
		} else if curVer == nil || curVer.Generation != ifGenMatch {
			g.mu.Unlock()
			writeJSONError(w, http.StatusPreconditionFailed, "FAILED_PRECONDITION", "Precondition failed: generation mismatch")
			return
		}
	}
	ver := g.buildObjectVersion(bucket, destName, ct, sc, req.Destination.Metadata, buf.Bytes())
	b.objects[destName] = append(b.objects[destName], ver)
	wireObj := ver.wire()
	g.mu.Unlock()

	writeGCSJSON(w, http.StatusOK, wireObj)
}

func (g *GCSEmulator) handleListObjects(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	versions := strings.EqualFold(q.Get("versions"), "true")
	pageToken := q.Get("pageToken")
	maxResults := 0
	if mr := q.Get("maxResults"); mr != "" {
		if n, err := strconv.Atoi(mr); err == nil && n > 0 {
			maxResults = n
		}
	}

	g.mu.RLock()
	b, ok := g.buckets[bucket]
	if !ok {
		g.mu.RUnlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Bucket not found")
		return
	}

	names := make([]string, 0, len(b.objects))
	for k := range b.objects {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		names = append(names, k)
	}
	sort.Strings(names)

	type listEntry struct {
		sortKey  string
		isPrefix bool
		item     gcsObjectWire
	}
	var merged []listEntry
	prefixSet := make(map[string]struct{})
	for _, name := range names {
		vers := b.objects[name]
		if len(vers) == 0 {
			continue
		}
		if delimiter != "" {
			rest := strings.TrimPrefix(name, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				if _, seen := prefixSet[cp]; !seen {
					prefixSet[cp] = struct{}{}
					merged = append(merged, listEntry{sortKey: cp, isPrefix: true})
				}
				continue
			}
		}
		if versions {
			for _, v := range vers {
				merged = append(merged, listEntry{sortKey: name, item: v.wire()})
			}
		} else {
			merged = append(merged, listEntry{sortKey: name, item: vers[len(vers)-1].wire()})
		}
	}
	g.mu.RUnlock()

	sort.SliceStable(merged, func(i, j int) bool {
		return merged[i].sortKey < merged[j].sortKey
	})

	startIdx := 0
	if pageToken != "" {
		if idx, err := strconv.Atoi(pageToken); err == nil && idx >= 0 && idx <= len(merged) {
			startIdx = idx
		} else {
			startIdx = len(merged)
		}
	}
	page := merged[startIdx:]
	nextToken := ""
	if maxResults > 0 && maxResults < len(page) {
		nextToken = strconv.Itoa(startIdx + maxResults)
		page = page[:maxResults]
	}

	items := make([]gcsObjectWire, 0, len(page))
	prefixes := make([]string, 0)
	for _, e := range page {
		if e.isPrefix {
			prefixes = append(prefixes, e.sortKey)
		} else {
			items = append(items, e.item)
		}
	}

	writeGCSJSON(w, http.StatusOK, map[string]any{
		"kind":          "storage#objects",
		"items":         items,
		"prefixes":      prefixes,
		"nextPageToken": nextToken,
	})
}

func (g *GCSEmulator) buildObjectVersion(bucket, name, ct, sc string, meta map[string]string, data []byte) *gcsObjectVersion {
	now := time.Now().UTC()
	gen := now.UnixNano() + g.genSeq.Add(1)
	md5Sum := md5.Sum(data)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc32.Checksum(data, gcsCRC32CTable))
	return &gcsObjectVersion{
		Bucket:         bucket,
		Name:           name,
		Generation:     gen,
		Metageneration: 1,
		ContentType:    ct,
		StorageClass:   sc,
		TimeCreated:    now,
		Updated:        now,
		Metadata:       maps.Clone(meta),
		Data:           bytes.Clone(data),
		MD5Base64:      base64.StdEncoding.EncodeToString(md5Sum[:]),
		CRC32CBase64:   base64.StdEncoding.EncodeToString(crcBuf[:]),
		ETag:           fmt.Sprintf(`"%x"`, md5Sum),
	}
}

func findObjectVersion(vers []*gcsObjectVersion, genFilter string) *gcsObjectVersion {
	if len(vers) == 0 {
		return nil
	}
	if genFilter == "" {
		return vers[len(vers)-1]
	}
	gen, err := strconv.ParseInt(genFilter, 10, 64)
	if err != nil {
		return nil
	}
	for _, v := range vers {
		if v.Generation == gen {
			return v
		}
	}
	return nil
}

func parseByteRange(hdr string, total int64) (int64, int64, bool) {
	if total <= 0 || !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(hdr, "bytes="))
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= total {
			return 0, total - 1, true
		}
		return total - suffix, total - 1, true
	}
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 || start >= total {
		return 0, 0, false
	}
	if endStr == "" {
		return start, total - 1, true
	}
	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return 0, 0, false
	}
	if end >= total {
		end = total - 1
	}
	return start, end, true
}

func writeGCSJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func isValidGCSStorageClass(sc string) bool {
	switch sc {
	case "STANDARD", "MULTI_REGIONAL", "REGIONAL", "NEARLINE", "COLDLINE", "ARCHIVE", "DURABLE_REDUCED_AVAILABILITY":
		return true
	default:
		return false
	}
}
