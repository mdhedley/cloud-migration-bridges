package cosmos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// Config configures the Azure Cosmos NoSQL & Azure Table HTTP Handler.
type Config struct {
	BridgeName            string
	TerraformModule       string
	SchemaMode            codec.SchemaMode
	OverflowMode          OverflowMode
	StrictLimit           bool
	MaxResidualScanDocs   int
	UnlimitedResidualScan bool
	AdvertisedEndpoint    string
	Metrics               *telemetry.Metrics
	JWKSVerifier          *auth.JWKSVerifier
	Semantics             *semantics.Evaluator
}

// Handler translates Cosmos DB SQL REST (Gateway mode) and Azure Table OData REST
// requests onto nosqlstore.Store.
type Handler struct {
	store                 nosqlstore.Store
	catalog               *Catalog
	bridgeName            string
	tfModule              string
	schemaMode            codec.SchemaMode
	overflowMode          OverflowMode
	strictLimit           bool
	maxResidualScanDocs   int
	unlimitedResidualScan bool
	advertisedHost        string
	metrics               *telemetry.Metrics
	jwksVerifier          *auth.JWKSVerifier
	semantics             *semantics.Evaluator
	lastLSN               atomic.Int64
}

// NewHandler constructs a Cosmos & Azure Table Handler.
func NewHandler(store nosqlstore.Store, catalog *Catalog, cfg Config) *Handler {
	if catalog == nil {
		catalog = NewDefaultCatalog()
	}
	if cfg.BridgeName == "" {
		cfg.BridgeName = "azure-cosmos-nosql"
	}
	if cfg.TerraformModule == "" {
		cfg.TerraformModule = "//terraform/modules/azure-cosmos-nosql"
	}
	if cfg.SchemaMode == "" {
		cfg.SchemaMode = codec.SchemaModeBilingualNative
	}
	if cfg.OverflowMode == "" {
		cfg.OverflowMode = OverflowModeFromEnv()
	}
	if cfg.MaxResidualScanDocs <= 0 && !cfg.UnlimitedResidualScan {
		cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan = nosqlstore.MaxResidualScanDocsFromEnv()
	}
	return &Handler{
		store:                 store,
		catalog:               catalog,
		bridgeName:            cfg.BridgeName,
		tfModule:              cfg.TerraformModule,
		schemaMode:            cfg.SchemaMode,
		overflowMode:          cfg.OverflowMode,
		strictLimit:           cfg.StrictLimit,
		maxResidualScanDocs:   cfg.MaxResidualScanDocs,
		unlimitedResidualScan: cfg.UnlimitedResidualScan,
		advertisedHost:        strings.TrimSpace(cfg.AdvertisedEndpoint),
		metrics:               cfg.Metrics,
		jwksVerifier:          cfg.JWKSVerifier,
		semantics:             cfg.Semantics,
	}
}

// Catalog returns the Cosmos/Table catalog.
func (h *Handler) Catalog() *Catalog {
	return h.catalog
}

func (h *Handler) observeBackend(ctx context.Context, op string, start time.Time) {
	if h.metrics == nil {
		return
	}
	_ = ctx
	h.metrics.ObserveBackendDuration(h.bridgeName, op, h.store.BackendName(), time.Since(start))
}

func (h *Handler) bumpLSN() int64 {
	return h.lastLSN.Add(1)
}

func (h *Handler) recordLSN(lsn int64) {
	for {
		cur := h.lastLSN.Load()
		if lsn <= cur {
			return
		}
		if h.lastLSN.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

func (h *Handler) currentLSN() int64 {
	return h.lastLSN.Load()
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if cls.AzureSurface == "table" {
		_, isTablesMeta, tbl, _, _, _, ok := parseTablePath(r.URL.Path)
		if !ok {
			return cpguard.EvalRequest{}, false
		}
		if isTablesMeta {
			switch r.Method {
			case http.MethodPost:
				tableName := peekJSONStringField(r, "TableName")
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlWrite,
					Operation: "CreateTable",
					Resource:  "table:" + tableName,
					Checker:   h.catalog.Exists,
				}, true
			case http.MethodDelete:
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlDestructive,
					Operation: "DeleteTable",
					Resource:  "table:" + tbl,
				}, true
			default:
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlRead,
					Operation: "ListTables",
				}, true
			}
		}
		return cpguard.EvalRequest{Class: cpguard.ClassData, Operation: "TableData"}, true
	}

	segs := splitPathSegments(r.URL.Path)
	if len(segs) == 0 || (len(segs) == 1 && segs[0] == "addresses") {
		return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "GetDatabaseAccount"}, true
	}
	if segs[0] == "dbs" {
		switch len(segs) {
		case 1:
			if r.Method == http.MethodPost {
				dbName := peekJSONStringField(r, "id")
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlWrite,
					Operation: "CreateDatabase",
					Resource:  dbName,
					Checker:   h.catalog.Exists,
				}, true
			}
			return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "ListDatabases"}, true
		case 2:
			if r.Method == http.MethodDelete {
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlDestructive,
					Operation: "DeleteDatabase",
					Resource:  segs[1],
				}, true
			}
			return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "ReadDatabase", Resource: segs[1]}, true
		case 3:
			if segs[2] == "colls" {
				if r.Method == http.MethodPost {
					collName := peekJSONStringField(r, "id")
					return cpguard.EvalRequest{
						Class:     cpguard.ClassControlWrite,
						Operation: "CreateContainer",
						Resource:  segs[1] + "/" + collName,
						Checker:   h.catalog.Exists,
					}, true
				}
				return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "ListContainers", Resource: segs[1]}, true
			}
		case 4:
			if segs[2] == "colls" {
				switch r.Method {
				case http.MethodPut:
					return cpguard.EvalRequest{
						Class:     cpguard.ClassControlWrite,
						Operation: "ReplaceContainer",
						Resource:  segs[1] + "/" + segs[3],
						Checker:   h.catalog.Exists,
					}, true
				case http.MethodDelete:
					return cpguard.EvalRequest{
						Class:     cpguard.ClassControlDestructive,
						Operation: "DeleteContainer",
						Resource:  segs[1] + "/" + segs[3],
					}, true
				default:
					return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "ReadContainer", Resource: segs[1] + "/" + segs[3]}, true
				}
			}
		case 5:
			if segs[2] == "colls" && segs[4] == "pkranges" {
				return cpguard.EvalRequest{Class: cpguard.ClassControlRead, Operation: "ReadPartitionKeyRanges", Resource: segs[1] + "/" + segs[3]}, true
			}
		}
	}
	return cpguard.EvalRequest{Class: cpguard.ClassData, Operation: "CosmosData"}, true
}

// AuditTargetExtractor populates resource, rawKey, gcpService, gcpResource, and category.
func (h *Handler) AuditTargetExtractor(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	if cls.AzureSurface == "table" {
		isBatch, isTablesMeta, tbl, pk, rk, _, _ := parseTablePath(r.URL.Path)
		cat := audit.CategoryDataRead
		if isTablesMeta {
			if r.Method == http.MethodPost || r.Method == http.MethodDelete {
				cat = audit.CategoryAdminWrite
			} else {
				cat = audit.CategoryAdminRead
			}
		} else if isBatch || r.Method != http.MethodGet && r.Method != http.MethodHead {
			cat = audit.CategoryDataWrite
		}
		rawKey := ""
		if pk != "" || rk != "" {
			rawKey = pk + "#" + rk
		}
		return audit.TargetInfo{
			Resource:    tbl,
			RawKey:      rawKey,
			GCPService:  h.store.BackendName(),
			GCPResource: tbl,
			Category:    cat,
		}
	}

	segs := splitPathSegments(r.URL.Path)
	var db, coll, docID string
	if len(segs) >= 2 && segs[0] == "dbs" {
		db = segs[1]
	}
	if len(segs) >= 4 && segs[2] == "colls" {
		coll = segs[3]
	}
	if len(segs) >= 6 && segs[4] == "docs" {
		docID = segs[5]
	}
	pkKey, _, _ := ExtractPartitionKey(r)
	rawKey := ""
	if pkKey != "" || docID != "" {
		rawKey = pkKey + "#" + docID
	}
	resource := db
	if coll != "" {
		resource = db + "/" + coll
	}
	cat := audit.CategoryDataRead
	if len(segs) <= 4 || (len(segs) == 5 && segs[4] == "pkranges") {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			cat = audit.CategoryAdminRead
		} else {
			cat = audit.CategoryAdminWrite
		}
	} else if r.Method != http.MethodGet && r.Method != http.MethodHead {
		if isCosmosQueryRequest(r) {
			cat = audit.CategoryDataRead
		} else {
			cat = audit.CategoryDataWrite
		}
	}
	return audit.TargetInfo{
		Resource:    resource,
		RawKey:      rawKey,
		GCPService:  h.store.BackendName(),
		GCPResource: coll,
		Category:    cat,
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	cls, ok := protocol.ClassificationFromContext(ctx)
	if !ok {
		var err error
		cls, err = protocol.Classify(r)
		if err != nil {
			return err
		}
	}

	if cls.Protocol != protocol.ProtocolAzureREST {
		return badRequestErr("Unsupported protocol for azure-cosmos-nosql bridge; expected Azure REST")
	}

	// Enforce explicit Authorization: Bearer / type=aad token verification even in
	// WORKLOAD_PASSTHROUGH so forged JWTs always fail closed with 401 Unauthorized.
	if err := h.verifyExplicitBearerToken(ctx, r); err != nil {
		return err
	}

	if cls.AzureSurface == "table" {
		return h.handleTableREST(ctx, w, r)
	}
	return h.handleCosmosREST(ctx, w, r)
}

func (h *Handler) verifyExplicitBearerToken(ctx context.Context, r *http.Request) error {
	if r == nil {
		return nil
	}
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			Origin:     errmap.OriginBridgeAuth,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Conflicting or multiple Authorization headers are not permitted.",
			Cause:      err,
		}
	}
	rawTok, hasToken := extractExplicitCosmosJWT(authHdr)
	if !hasToken {
		return nil
	}
	if rawTok == "" || h.jwksVerifier == nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			Origin:     errmap.OriginBridgeAuth,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Invalid or unauthorized Bearer token.",
		}
	}
	claims, err := h.jwksVerifier.Verify(ctx, rawTok)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			Origin:     errmap.OriginBridgeAuth,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Invalid or unauthorized Bearer token.",
			Cause:      err,
		}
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

func extractExplicitCosmosJWT(authHdr string) (string, bool) {
	if tok, isBearer := auth.ParseBearerToken(authHdr); isBearer {
		return tok, true
	}
	trimmed := strings.TrimSpace(authHdr)
	if trimmed == "" {
		return "", false
	}
	lower := strings.ToLower(trimmed)
	if !strings.Contains(lower, "=") && !strings.Contains(lower, "%3d") {
		return "", false
	}
	if strings.HasPrefix(lower, "aws4-") ||
		strings.HasPrefix(lower, "sharedkey ") ||
		strings.HasPrefix(lower, "sharedkeylite ") ||
		strings.HasPrefix(lower, "sharedaccesssignature ") {
		return "", false
	}
	// Parse key=value pairs individually so an invalid percent escape in sig
	// (e.g. %ZZ) never aborts unescaping type%3daad, and fail closed if any
	// type= parameter is aad or duplicate type= parameters appear.
	var hasAAD bool
	var typeCount int
	var sig string
	for _, part := range strings.Split(strings.ReplaceAll(trimmed, "%26", "&"), "&") {
		k, v, ok := splitCosmosAuthKV(part)
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "type":
			typeCount++
			if strings.EqualFold(strings.TrimSpace(v), "aad") {
				hasAAD = true
			}
		case "sig":
			sig = strings.TrimSpace(v)
		}
	}
	if !hasAAD {
		return "", false
	}
	if typeCount > 1 {
		return "", true
	}
	return sig, true
}

func splitCosmosAuthKV(part string) (string, string, bool) {
	eqIdx := strings.IndexByte(part, '=')
	pctIdx := indexFold(part, "%3d")
	var rawK, rawV string
	switch {
	case eqIdx >= 0 && (pctIdx < 0 || eqIdx < pctIdx):
		rawK, rawV = part[:eqIdx], part[eqIdx+1:]
	case pctIdx >= 0:
		rawK, rawV = part[:pctIdx], part[pctIdx+3:]
	default:
		return "", "", false
	}
	return unescapeCosmosComponent(rawK), unescapeCosmosComponent(rawV), true
}

func unescapeCosmosComponent(s string) string {
	if u, err := url.PathUnescape(s); err == nil {
		return u
	}
	return s
}

func indexFold(s, sub string) int {
	if len(sub) == 0 {
		return 0
	}
	if len(s) < len(sub) {
		return -1
	}
	for i := 0; i <= len(s)-len(sub); i++ {
		if strings.EqualFold(s[i:i+len(sub)], sub) {
			return i
		}
	}
	return -1
}

func (h *Handler) handleCosmosREST(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	segs := splitPathSegments(r.URL.Path)

	// GET / -> DatabaseAccount discovery
	if len(segs) == 0 {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			return badRequestErr("Unsupported method on Cosmos root endpoint")
		}
		return h.handleGetDatabaseAccount(ctx, w, r)
	}

	// POST /addresses -> Direct TCP (rntbd) guardrail
	if len(segs) == 1 && segs[0] == "addresses" {
		return badRequestErr("Direct TCP (rntbd) is not supported by cloud-migration-bridges; configure ConnectionMode.Gateway.")
	}

	if segs[0] != "dbs" {
		return badRequestErr(fmt.Sprintf("Unknown Cosmos resource path %q", r.URL.Path))
	}

	// /dbs
	if len(segs) == 1 {
		switch r.Method {
		case http.MethodGet:
			dbs := h.catalog.ListDatabases()
			out := make([]map[string]any, 0, len(dbs))
			for _, d := range dbs {
				out = append(out, databaseWireMap(d))
			}
			setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
			return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
				"_rid":      "",
				"Databases": out,
				"_count":    len(out),
			})
		case http.MethodPost:
			body, err := readBoundedBody(r, 1<<20)
			if err != nil {
				return err
			}
			var req struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.ID) == "" {
				return badRequestErr("Database id is required")
			}
			db := h.catalog.EnsureDatabase(strings.TrimSpace(req.ID))
			setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(h.currentLSN()))
			return writeJSONWithStatus(w, r, http.StatusCreated, databaseWireMap(db))
		default:
			return badRequestErr("Unsupported method on /dbs")
		}
	}

	dbName, _ := url.PathUnescape(segs[1])

	// /dbs/{db}
	if len(segs) == 2 {
		switch r.Method {
		case http.MethodGet:
			dbSchema, ok := h.catalog.GetDatabase(dbName)
			if !ok {
				return containerNotFoundErr(dbName, "")
			}
			setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
			return writeJSONWithStatus(w, r, http.StatusOK, databaseWireMap(dbSchema))
		case http.MethodDelete:
			if !h.catalog.DeleteDatabase(dbName) {
				return containerNotFoundErr(dbName, "")
			}
			setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(h.currentLSN()))
			w.WriteHeader(http.StatusNoContent)
			return nil
		default:
			return badRequestErr("Unsupported method on /dbs/{db}")
		}
	}

	if segs[2] != "colls" {
		return badRequestErr("Unsupported Cosmos resource under database")
	}

	// /dbs/{db}/colls
	if len(segs) == 3 {
		switch r.Method {
		case http.MethodGet:
			dbSchema, ok := h.catalog.GetDatabase(dbName)
			if !ok {
				return containerNotFoundErr(dbName, "")
			}
			colls, _ := h.catalog.ListContainers(dbSchema.ID)
			out := make([]map[string]any, 0, len(colls))
			for _, c := range colls {
				out = append(out, containerWireMap(dbSchema.ID, c))
			}
			setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosDBAltContentPath(dbSchema.ID))
			return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
				"_rid":                dbSchema.RID,
				"DocumentCollections": out,
				"_count":              len(out),
			})
		case http.MethodPost:
			dbSchema, ok := h.catalog.GetDatabase(dbName)
			if !ok {
				return containerNotFoundErr(dbName, "")
			}
			body, err := readBoundedBody(r, 1<<20)
			if err != nil {
				return err
			}
			var req struct {
				ID           string          `json:"id"`
				PartitionKey PartitionKeyDef `json:"partitionKey"`
				DefaultTTL   int64           `json:"defaultTtl"`
			}
			if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.ID) == "" {
				return badRequestErr("Container id is required")
			}
			cs := h.catalog.EnsureContainer(dbSchema.ID, ContainerSchema{
				ID:           strings.TrimSpace(req.ID),
				PartitionKey: req.PartitionKey,
				DefaultTTL:   req.DefaultTTL,
			})
			_ = h.store.EnsureCollection(ctx, cs.ID)
			setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(h.currentLSN()))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosDBAltContentPath(dbSchema.ID))
			return writeJSONWithStatus(w, r, http.StatusCreated, containerWireMap(dbSchema.ID, cs))
		default:
			return badRequestErr("Unsupported method on /colls")
		}
	}

	collName, _ := url.PathUnescape(segs[3])

	// /dbs/{db}/colls/{coll}
	if len(segs) == 4 {
		switch r.Method {
		case http.MethodGet:
			cs, ok := h.catalog.GetContainer(dbName, collName)
			if !ok {
				return containerNotFoundErr(dbName, collName)
			}
			canonDB := cs.Database
			if canonDB == "" {
				canonDB = dbName
			}
			setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosDBAltContentPath(canonDB))
			return writeJSONWithStatus(w, r, http.StatusOK, containerWireMap(canonDB, cs))
		case http.MethodPut:
			cs, ok := h.catalog.GetContainer(dbName, collName)
			if !ok {
				return containerNotFoundErr(dbName, collName)
			}
			canonDB := cs.Database
			if canonDB == "" {
				canonDB = dbName
			}
			setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(h.currentLSN()))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosDBAltContentPath(canonDB))
			return writeJSONWithStatus(w, r, http.StatusOK, containerWireMap(canonDB, cs))
		case http.MethodDelete:
			cs, ok := h.catalog.GetContainer(dbName, collName)
			if !ok {
				return containerNotFoundErr(dbName, collName)
			}
			canonDB := cs.Database
			if canonDB == "" {
				canonDB = dbName
			}
			if !h.catalog.DeleteContainer(canonDB, cs.ID) {
				return containerNotFoundErr(dbName, collName)
			}
			_ = h.store.DeleteCollection(ctx, cs.ID)
			setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(h.currentLSN()))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosDBAltContentPath(canonDB))
			w.WriteHeader(http.StatusNoContent)
			return nil
		default:
			return badRequestErr("Unsupported method on /colls/{coll}")
		}
	}

	subRes := segs[4]
	// Stored procedures, triggers, UDFs -> 501 NotImplemented
	if subRes == "sprocs" || subRes == "triggers" || subRes == "udfs" {
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Code:       "NotImplemented",
			HTTPStatus: http.StatusNotImplemented,
			Message:    fmt.Sprintf("Server-side %s are not supported; migrate to TransactionalBatch or Stage 2 transactions.", subRes),
		}
	}

	// Verify container exists before pkranges/docs operations (404 substatus 1003 if missing!).
	schema, ok := h.catalog.GetContainer(dbName, collName)
	if !ok && subRes == "pkranges" {
		if dbSchema, dbOk := h.catalog.GetDatabase(dbName); dbOk && collName == dbSchema.RID && len(dbSchema.Containers) == 1 {
			for _, cs := range dbSchema.Containers {
				schema = cs
				ok = true
				break
			}
		}
	}
	if !ok {
		return containerNotFoundErr(dbName, collName)
	}
	canonDB := schema.Database
	if canonDB == "" {
		canonDB = dbName
	}

	if subRes == "pkranges" {
		n := schema.ChangeFeedVirtualRanges
		if n <= 1 {
			n = 1
		}
		etag := fmt.Sprintf(`"%s-pkranges-%d"`, schema.RID, n)
		setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
		w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(canonDB, schema.ID))
		w.Header().Set("ETag", etag)
		if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm != "" && etagMatches(inm, etag) {
			w.Header().Set("x-ms-item-count", "0")
			w.WriteHeader(http.StatusNotModified)
			return nil
		}

		ranges := make([]map[string]any, 0, n)
		if n == 1 {
			ranges = append(ranges, map[string]any{
				"id":           "0",
				"minInclusive": "",
				"maxExclusive": "FF",
				"ridPrefix":    0,
				"status":       "online",
				"parents":      []any{},
				"_etag":        etag,
				"lsn":          int64(1),
			})
		} else {
			bounds := make([]string, n+1)
			bounds[0] = ""
			bounds[n] = "FF"
			for i := 1; i < n; i++ {
				bounds[i] = fmt.Sprintf("%02X", (i*256)/n)
			}
			for i := 0; i < n; i++ {
				ranges = append(ranges, map[string]any{
					"id":           strconv.Itoa(i),
					"minInclusive": bounds[i],
					"maxExclusive": bounds[i+1],
					"ridPrefix":    i,
					"status":       "online",
					"parents":      []any{},
					"_etag":        etag,
					"lsn":          int64(1),
				})
			}
		}
		w.Header().Set("x-ms-item-count", strconv.Itoa(len(ranges)))
		return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
			"_rid":               schema.RID,
			"PartitionKeyRanges": ranges,
			"_count":             len(ranges),
		})
	}

	if subRes != "docs" {
		return badRequestErr(fmt.Sprintf("Unsupported Cosmos sub-resource %q", subRes))
	}

	// /dbs/{db}/colls/{coll}/docs
	if len(segs) == 5 {
		switch r.Method {
		case http.MethodGet:
			if aim := strings.ToLower(r.Header.Get("A-IM")); strings.Contains(aim, "feed") {
				if err := h.checkConsistency(ctx, r, "ReadChangeFeed"); err != nil {
					return err
				}
				return h.handleChangeFeed(ctx, w, r, canonDB, schema)
			}
			return h.handleListDocs(ctx, w, r, canonDB, schema)
		case http.MethodPost:
			return h.handlePostDocs(ctx, w, r, canonDB, schema)
		default:
			return badRequestErr("Unsupported method on /docs")
		}
	}

	// /dbs/{db}/colls/{coll}/docs/{id}
	docID, _ := url.PathUnescape(segs[5])
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return h.handleGetDoc(ctx, w, r, canonDB, schema, docID)
	case http.MethodPut:
		return h.handleReplaceDoc(ctx, w, r, canonDB, schema, docID)
	case http.MethodPatch:
		return h.handlePatchDoc(ctx, w, r, canonDB, schema, docID)
	case http.MethodDelete:
		return h.handleDeleteDoc(ctx, w, r, canonDB, schema, docID)
	default:
		return badRequestErr("Unsupported method on /docs/{id}")
	}
}

func (h *Handler) handleGetDatabaseAccount(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	_ = h.store.HealthCheck(ctx)
	h.observeBackend(ctx, "GetDatabaseAccount", start)

	scheme := "http"
	xfp := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0])
	if r.TLS != nil || strings.EqualFold(xfp, "https") {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = h.advertisedHost
	}
	if host == "" {
		host = "127.0.0.1:8082"
	}
	endpoint := fmt.Sprintf("%s://%s/", scheme, host)

	setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
	return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
		"_self": "",
		"id":    "gcp-migration-bridge-cosmos",
		"_rid":  deterministicRID("db", "gcp-cosmos"),
		"writableLocations": []map[string]any{
			{"name": "Local", "databaseAccountEndpoint": endpoint},
		},
		"readableLocations": []map[string]any{
			{"name": "Local", "databaseAccountEndpoint": endpoint},
		},
		"enableMultipleWriteLocations": false,
		"userConsistencyPolicy": map[string]any{
			"defaultConsistencyLevel": "Session",
			"maxStalenessPrefix":      100,
			"maxIntervalInSeconds":    5,
		},
		"defaultConsistencyLevel":  "Session",
		"addressesLink":            "/addresses",
		"databasesLink":            "/dbs/",
		"queryEngineConfiguration": `{"maxSqlQueryInputLength":262144}`,
	})
}

func isCosmosQueryRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-documentdb-isquery")), "true") ||
		strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-documentdb-query")), "true") {
		return true
	}
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct != "" {
		if semi := strings.IndexByte(ct, ';'); semi >= 0 {
			ct = strings.TrimSpace(ct[:semi])
		}
		if strings.EqualFold(ct, "application/query+json") {
			return true
		}
	}
	return false
}

func (h *Handler) checkConsistency(ctx context.Context, r *http.Request, op string) error {
	if r == nil {
		return nil
	}
	lvl := strings.TrimSpace(r.Header.Get("x-ms-consistency-level"))
	if lvl == "" {
		return nil
	}
	backend := "memory"
	if h.store != nil && strings.TrimSpace(h.store.BackendName()) != "" {
		backend = strings.ToLower(strings.TrimSpace(h.store.BackendName()))
	}
	isSpanner := backend == "spanner"
	if strings.EqualFold(lvl, "Linearizable") || (strings.EqualFold(lvl, "Strong") && !isSpanner) {
		if !isSpanner {
			msg := fmt.Sprintf("x-ms-consistency-level: %s requires backend_profile=spanner (external consistency); active backend_profile=%s does not guarantee linearizable reads", lvl, backend)
			return h.semantics.Check(ctx, semantics.GuardCosmosConsistencyLevelMismatch, op, msg, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "BadRequest",
				HTTPStatus: http.StatusBadRequest,
				Message:    msg,
			})
		}
	}
	return nil
}

func (h *Handler) validateSQLQuery(ctx context.Context, rawQuery string) error {
	q, err := ParseCosmosSQL(rawQuery)
	if err != nil {
		return badRequestErr("Invalid Cosmos SQL syntax: " + err.Error())
	}
	if verr := ValidateCosmosSQLAST(q); verr != nil {
		var uerr *UnsupportedSQLBuiltinError
		if errors.As(verr, &uerr) {
			return h.semantics.Check(ctx, semantics.GuardCosmosUnsupportedSQLBuiltin, "QueryItems", uerr.Error(), unsupportedSQLDomainErr(uerr))
		}
		return badRequestErr(verr.Error())
	}
	return nil
}

func singlePartitionAltPK(schema ContainerSchema, pkKey string) (string, bool) {
	if !schema.SinglePartition {
		return "", false
	}
	switch pkKey {
	case "0":
		return "__undefined__", true
	case "__undefined__":
		return "0", true
	default:
		return "", false
	}
}

func (h *Handler) handlePostDocs(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema) error {
	body, err := readBoundedBody(r, MaxCosmosItemBytes+64*1024)
	if err != nil {
		return err
	}

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-cosmos-is-query-plan-request")), "true") {
		var req SQLQueryRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return badRequestErr("Invalid query plan JSON")
		}
		if err := h.validateSQLQuery(ctx, req.Query); err != nil {
			return err
		}
		plan, err := BuildQueryPlanV2(req.Query)
		if err != nil {
			return err
		}
		setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(h.currentLSN()))
		w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
		return writeJSONWithStatus(w, r, http.StatusOK, plan)
	}

	if isCosmosQueryRequest(r) {
		if err := h.checkConsistency(ctx, r, "QueryItems"); err != nil {
			return err
		}
		return h.handleSQLQuery(ctx, w, r, db, schema, body)
	}

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-cosmos-is-batch-request")), "true") {
		if err := h.checkConsistency(ctx, r, "TransactionalBatch"); err != nil {
			return err
		}
		pkKey, hasPK, err := ExtractPartitionKey(r)
		if err != nil {
			return err
		}
		if !hasPK {
			return badRequestErr("x-ms-documentdb-partitionkey header is required for TransactionalBatch")
		}
		return h.handleTransactionalBatch(ctx, w, r, db, schema, pkKey, body)
	}

	if err := h.checkConsistency(ctx, r, "CreateOrUpsertItem"); err != nil {
		return err
	}

	// Create or Upsert
	payload, err := decodeJSONMapPreserveInts(body)
	if err != nil {
		return badRequestErr("Invalid document JSON")
	}

	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	if !hasPK {
		derived, ok := DerivePartitionKeyFromDoc(schema, payload)
		if !ok {
			return badRequestErr("x-ms-documentdb-partitionkey header is required")
		}
		pkKey = derived
	}

	isUpsert := strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-documentdb-is-upsert")), "true")
	now := time.Now().UTC()
	doc, overflow, err := EncodeCosmosDocument(schema, pkKey, payload, h.schemaMode, h.overflowMode, h.strictLimit, now)
	if err != nil {
		return err
	}

	var (
		saved   *nosqlstore.Document
		existed bool
	)
	start := time.Now()
	if isUpsert {
		err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
			existing, gerr := tx.Get(tctx, schema.ID, doc.ID)
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				if altPK, altOK := singlePartitionAltPK(schema, pkKey); altOK {
					idStr, _ := payload["id"].(string)
					if altDoc, altErr := tx.Get(tctx, schema.ID, CosmosDocID(altPK, idStr)); altErr == nil {
						existing = altDoc
						gerr = nil
						var encErr error
						doc, overflow, encErr = EncodeCosmosDocument(schema, altPK, payload, h.schemaMode, h.overflowMode, h.strictLimit, now)
						if encErr != nil {
							return encErr
						}
					}
				}
			}
			existed = gerr == nil
			var precond nosqlstore.Precondition
			if im := strings.TrimSpace(r.Header.Get("If-Match")); im != "" {
				var cerr error
				precond, cerr = CheckIfMatch(im, existing)
				if cerr != nil {
					return cerr
				}
			}
			return SaveCosmosDocWithOverflow(tctx, tx, doc, overflow, precond)
		})
		if err == nil {
			saved, _ = h.store.Get(ctx, schema.ID, doc.ID)
		}
	} else if len(overflow) == 0 {
		saved, err = h.store.Put(ctx, doc, nosqlstore.Precondition{MustNotExist: true})
	} else {
		err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
			return SaveCosmosDocWithOverflow(tctx, tx, doc, overflow, nosqlstore.Precondition{MustNotExist: true})
		})
		if err == nil {
			saved, _ = h.store.Get(ctx, schema.ID, doc.ID)
		}
	}
	h.observeBackend(ctx, "CreateOrUpsertItem", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrAlreadyExists) {
			return conflictErr(fmt.Sprintf("Entity with the specified id %q already exists.", doc.Fields["id"]))
		}
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return preconditionFailedErr("Precondition failed")
		}
		return err
	}
	if saved == nil {
		saved = doc
		saved.UpdateTime = now
	}
	lsn := saved.LSN
	if lsn == 0 {
		lsn = h.bumpLSN()
	} else {
		h.recordLSN(lsn)
	}

	out, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, saved)
	if derr != nil {
		return derr
	}
	status := http.StatusCreated
	if isUpsert && existed {
		status = http.StatusOK
	}
	etag := FormatCosmosETag(saved.UpdateTime)
	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(len(body), true, 0), FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("ETag", etag)
	return writeJSONWithStatus(w, r, status, out)
}

func (h *Handler) handleGetDoc(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, docID string) error {
	if err := h.checkConsistency(ctx, r, "ReadItem"); err != nil {
		return err
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	if !hasPK {
		return badRequestErr("x-ms-documentdb-partitionkey header is required")
	}

	start := time.Now()
	stored, err := h.store.Get(ctx, schema.ID, CosmosDocID(pkKey, docID))
	if errors.Is(err, nosqlstore.ErrNotFound) {
		if altPK, altOK := singlePartitionAltPK(schema, pkKey); altOK {
			if altStored, altErr := h.store.Get(ctx, schema.ID, CosmosDocID(altPK, docID)); altErr == nil {
				stored, err = altStored, nil
			}
		}
	}
	h.observeBackend(ctx, "ReadItem", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrNotFound) {
			return docNotFoundErr(docID)
		}
		return err
	}

	if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm != "" {
		if FormatCosmosETag(stored.UpdateTime) == inm {
			setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(stored.LSN))
			w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
			w.Header().Set("ETag", FormatCosmosETag(stored.UpdateTime))
			w.WriteHeader(http.StatusNotModified)
			return nil
		}
	}

	out, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, stored)
	if derr != nil {
		return derr
	}
	lsn := stored.LSN
	if lsn == 0 {
		lsn = h.currentLSN()
	} else {
		h.recordLSN(lsn)
	}
	etag := FormatCosmosETag(stored.UpdateTime)
	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(1024, false, 0), FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("ETag", etag)
	return writeJSONWithStatus(w, r, http.StatusOK, out)
}

func (h *Handler) handleReplaceDoc(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, docID string) error {
	if err := h.checkConsistency(ctx, r, "ReplaceItem"); err != nil {
		return err
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	if !hasPK {
		return badRequestErr("x-ms-documentdb-partitionkey header is required")
	}
	body, err := readBoundedBody(r, MaxCosmosItemBytes+64*1024)
	if err != nil {
		return err
	}
	payload, err := decodeJSONMapPreserveInts(body)
	if err != nil {
		return badRequestErr("Invalid document JSON")
	}
	if pid, ok := payload["id"].(string); !ok || pid == "" {
		payload["id"] = docID
	} else if pid != docID {
		return badRequestErr("Document id in body does not match URL id")
	}

	now := time.Now().UTC()
	doc, overflow, err := EncodeCosmosDocument(schema, pkKey, payload, h.schemaMode, h.overflowMode, h.strictLimit, now)
	if err != nil {
		return err
	}

	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	var saved *nosqlstore.Document
	start := time.Now()
	err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		existing, gerr := tx.Get(tctx, schema.ID, doc.ID)
		if errors.Is(gerr, nosqlstore.ErrNotFound) {
			if altPK, altOK := singlePartitionAltPK(schema, pkKey); altOK {
				if altDoc, altErr := tx.Get(tctx, schema.ID, CosmosDocID(altPK, docID)); altErr == nil {
					existing = altDoc
					gerr = nil
					var encErr error
					doc, overflow, encErr = EncodeCosmosDocument(schema, altPK, payload, h.schemaMode, h.overflowMode, h.strictLimit, now)
					if encErr != nil {
						return encErr
					}
				}
			}
		}
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				if ifMatch != "" {
					return preconditionFailedErr("Precondition failed: document not found")
				}
				return docNotFoundErr(docID)
			}
			return gerr
		}
		precond, cerr := CheckIfMatch(ifMatch, existing)
		if cerr != nil {
			return cerr
		}
		return SaveCosmosDocWithOverflow(tctx, tx, doc, overflow, precond)
	})
	h.observeBackend(ctx, "ReplaceItem", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return preconditionFailedErr("Precondition failed")
		}
		return err
	}

	saved, _ = h.store.Get(ctx, schema.ID, doc.ID)
	if saved == nil {
		saved = doc
		saved.UpdateTime = now
	}
	lsn := saved.LSN
	if lsn == 0 {
		lsn = h.bumpLSN()
	} else {
		h.recordLSN(lsn)
	}
	out, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, saved)
	if derr != nil {
		return derr
	}
	etag := FormatCosmosETag(saved.UpdateTime)
	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(len(body), true, 0), FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("ETag", etag)
	return writeJSONWithStatus(w, r, http.StatusOK, out)
}

func (h *Handler) handlePatchDoc(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, docID string) error {
	if err := h.checkConsistency(ctx, r, "PatchItem"); err != nil {
		return err
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	if !hasPK {
		return badRequestErr("x-ms-documentdb-partitionkey header is required")
	}
	body, err := readBoundedBody(r, MaxCosmosItemBytes)
	if err != nil {
		return err
	}
	var patchReq PatchRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&patchReq); err != nil {
		return badRequestErr("Invalid patch JSON payload")
	}
	for i := range patchReq.Operations {
		patchReq.Operations[i].Value = normalizeJSONNumbers(patchReq.Operations[i].Value)
	}
	if err := ValidatePatchRequest(patchReq); err != nil {
		return err
	}

	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	effectivePK := pkKey
	storeID := CosmosDocID(pkKey, docID)

	start := time.Now()
	err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		existing, gerr := tx.Get(tctx, schema.ID, storeID)
		if errors.Is(gerr, nosqlstore.ErrNotFound) {
			if altPK, altOK := singlePartitionAltPK(schema, pkKey); altOK {
				altID := CosmosDocID(altPK, docID)
				if altDoc, altErr := tx.Get(tctx, schema.ID, altID); altErr == nil {
					existing = altDoc
					gerr = nil
					effectivePK = altPK
					storeID = altID
				}
			}
		}
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				return docNotFoundErr(docID)
			}
			return gerr
		}
		precond, cerr := CheckIfMatch(ifMatch, existing)
		if cerr != nil {
			return cerr
		}
		decoded, derr := DecodeCosmosDocument(ctx, h.store, tx, db, schema, existing)
		if derr != nil {
			return derr
		}
		patched, perr := ApplyPatch(StripSystemFields(decoded), patchReq)
		if perr != nil {
			var domErr *errmap.DomainError
			if errors.As(perr, &domErr) && domErr.Origin == errmap.OriginBridgeSemanticStrict && h.semantics != nil {
				return h.semantics.Check(ctx, "cosmos.invalid_patch_path", "PatchItem", domErr.Message, domErr)
			}
			return perr
		}
		patched["id"] = docID
		now := time.Now().UTC()
		doc, overflow, encErr := EncodeCosmosDocument(schema, effectivePK, patched, h.schemaMode, h.overflowMode, h.strictLimit, now)
		if encErr != nil {
			return encErr
		}
		return SaveCosmosDocWithOverflow(tctx, tx, doc, overflow, precond)
	})
	h.observeBackend(ctx, "PatchItem", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return preconditionFailedErr("Precondition failed")
		}
		return err
	}

	saved, gerr := h.store.Get(ctx, schema.ID, storeID)
	if gerr != nil {
		return gerr
	}
	lsn := saved.LSN
	if lsn == 0 {
		lsn = h.bumpLSN()
	} else {
		h.recordLSN(lsn)
	}
	out, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, saved)
	if derr != nil {
		return derr
	}
	etag := FormatCosmosETag(saved.UpdateTime)
	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(len(body), true, 0), FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("ETag", etag)
	return writeJSONWithStatus(w, r, http.StatusOK, out)
}

func (h *Handler) handleDeleteDoc(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, docID string) error {
	if err := h.checkConsistency(ctx, r, "DeleteItem"); err != nil {
		return err
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	if !hasPK {
		return badRequestErr("x-ms-documentdb-partitionkey header is required")
	}

	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	storeID := CosmosDocID(pkKey, docID)

	start := time.Now()
	err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		existing, gerr := tx.Get(tctx, schema.ID, storeID)
		if errors.Is(gerr, nosqlstore.ErrNotFound) {
			if altPK, altOK := singlePartitionAltPK(schema, pkKey); altOK {
				altID := CosmosDocID(altPK, docID)
				if altDoc, altErr := tx.Get(tctx, schema.ID, altID); altErr == nil {
					existing = altDoc
					gerr = nil
					storeID = altID
				}
			}
		}
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				if ifMatch != "" {
					return preconditionFailedErr("Precondition failed: document not found")
				}
				return docNotFoundErr(docID)
			}
			return gerr
		}
		precond, cerr := CheckIfMatch(ifMatch, existing)
		if cerr != nil {
			return cerr
		}
		if err := tx.Delete(tctx, schema.ID, storeID, precond); err != nil {
			return err
		}
		if nChunks, ok := toInt64(existing.Fields[overflowCountField]); ok && nChunks > 0 {
			for i := 0; i < int(nChunks); i++ {
				chunkID := fmt.Sprintf("%s__%s__%04d", schema.ID, storeID, i)
				_ = tx.Delete(tctx, OverflowCollection, chunkID, nosqlstore.Precondition{})
			}
		}
		return nil
	})
	h.observeBackend(ctx, "DeleteItem", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return preconditionFailedErr("Precondition failed")
		}
		return err
	}

	lsn := h.bumpLSN()
	setCosmosHeaders(w.Header(), r, "5.00", FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *Handler) handleListDocs(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema) error {
	if err := h.checkConsistency(ctx, r, "ReadFeed"); err != nil {
		return err
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}
	prefix := ""
	if hasPK {
		prefix = nosqlstore.EncodeDocKeyComponent(pkKey) + "#~#"
	}
	start := time.Now()
	docs, _, err := h.store.ScanRange(ctx, nosqlstore.KeyRange{
		Collection: schema.ID,
		PrefixID:   prefix,
	})
	h.observeBackend(ctx, "ReadFeed", start)
	if err != nil {
		return err
	}
	out := make([]map[string]any, 0, len(docs))
	var maxLSN int64
	for _, d := range docs {
		if d.LSN > maxLSN {
			maxLSN = d.LSN
		}
		decoded, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, d)
		if derr != nil {
			return derr
		}
		out = append(out, decoded)
	}
	if maxLSN > 0 {
		h.recordLSN(maxLSN)
	}
	lsn := maxLSN
	if cur := h.currentLSN(); cur > lsn {
		lsn = cur
	}
	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(1024, false, len(docs)), FormatCosmosSessionToken(lsn))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("x-ms-item-count", strconv.Itoa(len(out)))
	return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
		"_rid":      schema.RID,
		"Documents": out,
		"_count":    len(out),
	})
}

func (h *Handler) effectiveMaxScanDocs() int {
	if h.unlimitedResidualScan {
		return 0
	}
	if h.maxResidualScanDocs > 0 {
		return h.maxResidualScanDocs
	}
	def, _ := nosqlstore.MaxResidualScanDocsFromEnv()
	return def
}

func (h *Handler) recordNoSQLQueryMetrics(plan cosmosPushdownPlan, stats nosqlstore.QueryStats, sawStats bool, returned int, err error) {
	if h.metrics == nil {
		return
	}
	backend := "memory"
	if h.store != nil && strings.TrimSpace(h.store.BackendName()) != "" {
		backend = h.store.BackendName()
	}
	mode := stats.Mode
	if mode == "" {
		if len(plan.query.Filters) > 0 || plan.query.KeyRange.PrefixID != "" || plan.query.KeyRange.StartAt != "" || plan.query.KeyRange.EndAt != "" {
			mode = "pushdown"
		} else {
			mode = "residual_scan"
		}
	}
	scanned := stats.ScannedDocs
	if !sawStats && err == nil {
		scanned = returned
	}
	if scanned > 0 {
		h.metrics.RecordNoSQLScanDocs(h.bridgeName, backend, mode, scanned)
	}
	reason := stats.FallbackReason
	if reason == "" && mode == "residual_scan" && plan.fallbackReason != "" {
		reason = plan.fallbackReason
	}
	if reason != "" {
		h.metrics.RecordNoSQLPushdownFallback(h.bridgeName, reason)
	}
}

func (h *Handler) checkScanLimitExceeded(ctx context.Context, op string, cause error) error {
	limit := h.effectiveMaxScanDocs()
	msg := fmt.Sprintf("Query residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS (%d); add a partition key or selective indexed predicate.", limit)
	domErr := &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeSemanticStrict,
		Code:       "BadRequest",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
		},
		Cause: cause,
	}
	if h.semantics == nil {
		return domErr
	}
	return h.semantics.Check(ctx, semantics.GuardNoSQLResidualScanLimitExceeded, op, msg, domErr)
}

func (h *Handler) handleSQLQuery(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, body []byte) error {
	var req SQLQueryRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil {
		return badRequestErr("Invalid SQL query JSON payload")
	}
	for i := range req.Parameters {
		req.Parameters[i].Value = normalizeJSONNumbers(req.Parameters[i].Value)
	}
	parsedQ, err := ParseCosmosSQL(req.Query)
	if err != nil {
		return badRequestErr("Invalid Cosmos SQL syntax: " + err.Error())
	}
	if verr := ValidateCosmosSQLAST(parsedQ); verr != nil {
		var uerr *UnsupportedSQLBuiltinError
		if errors.As(verr, &uerr) {
			return h.semantics.Check(ctx, semantics.GuardCosmosUnsupportedSQLBuiltin, "QueryItems", uerr.Error(), unsupportedSQLDomainErr(uerr))
		}
		return badRequestErr(verr.Error())
	}
	pkKey, hasPK, err := ExtractPartitionKey(r)
	if err != nil {
		return err
	}

	params := make(map[string]any, len(req.Parameters))
	for _, p := range req.Parameters {
		params[p.Name] = p.Value
	}
	maxItems := ParseMaxItemCount(r.Header.Get("x-ms-max-item-count"))
	cont := strings.TrimSpace(r.Header.Get("x-ms-continuation"))

	plan := planCosmosPushdown(parsedQ, schema, params, pkKey, hasPK, h.schemaMode, maxItems, cont, h.effectiveMaxScanDocs())

	var (
		qStats   nosqlstore.QueryStats
		sawStats bool
	)
	qCtx := nosqlstore.WithQueryObserver(ctx, func(st nosqlstore.QueryStats) {
		qStats = st
		sawStats = true
	})

	start := time.Now()
	rawDocs, _, err := nosqlstore.QueryFallback(qCtx, h.store, plan.query)
	h.observeBackend(ctx, "QueryItems", start)
	h.recordNoSQLQueryMetrics(plan, qStats, sawStats, len(rawDocs), err)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrScanLimitExceeded) {
			return h.checkScanLimitExceeded(ctx, "QueryItems", err)
		}
		return err
	}

	if len(plan.query.Filters) > 0 {
		overPrefix := schema.ID + "__" + plan.query.KeyRange.PrefixID
		overDocs, _, oerr := h.store.ScanRange(ctx, nosqlstore.KeyRange{
			Collection: OverflowCollection,
			PrefixID:   overPrefix,
		})
		if oerr != nil && !errors.Is(oerr, nosqlstore.ErrNotFound) {
			return oerr
		}
		if len(overDocs) > 0 {
			seen := make(map[string]struct{}, len(rawDocs))
			for _, d := range rawDocs {
				seen[d.ID] = struct{}{}
			}
			chunkPrefix := schema.ID + "__"
			missingSet := make(map[string]struct{})
			var missingIDs []string
			for _, od := range overDocs {
				if !strings.HasSuffix(od.ID, "__0000") || !strings.HasPrefix(od.ID, chunkPrefix) {
					continue
				}
				primaryID := strings.TrimSuffix(strings.TrimPrefix(od.ID, chunkPrefix), "__0000")
				if primaryID == "" {
					continue
				}
				if _, already := seen[primaryID]; already {
					continue
				}
				if _, added := missingSet[primaryID]; added {
					continue
				}
				missingSet[primaryID] = struct{}{}
				missingIDs = append(missingIDs, primaryID)
			}
			if len(missingIDs) > 0 {
				fetched, berr := h.store.BatchGet(ctx, schema.ID, missingIDs)
				if berr != nil {
					return berr
				}
				for _, id := range missingIDs {
					if d, ok := fetched[id]; ok && d != nil {
						rawDocs = append(rawDocs, d)
					}
				}
			}
		}
	}

	docs := make([]map[string]any, 0, len(rawDocs))
	for _, d := range rawDocs {
		decoded, derr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, d)
		if derr != nil {
			continue
		}
		docs = append(docs, decoded)
	}

	results, nextCont, qerr := ExecuteCosmosSQL(req, docs, maxItems, cont)
	if qerr != nil {
		return qerr
	}

	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(1024, false, len(docs)), FormatCosmosSessionToken(h.currentLSN()))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("x-ms-item-count", strconv.Itoa(len(results)))
	if nextCont != "" {
		w.Header().Set("x-ms-continuation", nextCont)
	}
	return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
		"_rid":      schema.RID,
		"Documents": results,
		"_count":    len(results),
	})
}

func etagMatches(headerVal, etag string) bool {
	normalize := func(s string) string {
		s = strings.TrimSpace(s)
		s = strings.TrimPrefix(s, "W/")
		s = strings.TrimPrefix(s, "w/")
		s = strings.Trim(s, `"`)
		return s
	}
	want := normalize(etag)
	if want == "" {
		return false
	}
	for _, part := range strings.Split(headerVal, ",") {
		if got := normalize(part); got != "" && got == want {
			return true
		}
	}
	return false
}

func cosmosDBAltContentPath(db string) string {
	return fmt.Sprintf("dbs/%s", url.PathEscape(db))
}

func cosmosCollAltContentPath(db, coll string) string {
	return fmt.Sprintf("dbs/%s/colls/%s", url.PathEscape(db), url.PathEscape(coll))
}

func setCosmosHeaders(h http.Header, r *http.Request, charge string, sessionTok string) {
	_, _, _ = protocol.SetAzureCommonHeaders(h, r, protocol.AzureHeaderOptions{})
	if h.Get("X-Ms-Activity-Id") == "" {
		h.Set("X-Ms-Activity-Id", uuid.NewString())
	}
	if charge != "" {
		h.Set("X-Ms-Request-Charge", charge)
	}
	if sessionTok != "" {
		h.Set("X-Ms-Session-Token", sessionTok)
	}
}

func writeJSONWithStatus(w http.ResponseWriter, r *http.Request, status int, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return nil
	}
	_, err = w.Write(body)
	return err
}

func databaseWireMap(d DatabaseSchema) map[string]any {
	return map[string]any{
		"id":     d.ID,
		"_rid":   d.RID,
		"_self":  fmt.Sprintf("dbs/%s/", url.PathEscape(d.ID)),
		"_etag":  FormatCosmosETag(d.CreatedAt),
		"_ts":    d.CreatedAt.Unix(),
		"_colls": "colls/",
		"_users": "users/",
	}
}

func containerWireMap(db string, c ContainerSchema) map[string]any {
	return map[string]any{
		"id":           c.ID,
		"_rid":         c.RID,
		"_self":        fmt.Sprintf("dbs/%s/colls/%s/", url.PathEscape(db), url.PathEscape(c.ID)),
		"_etag":        FormatCosmosETag(c.CreatedAt),
		"_ts":          c.CreatedAt.Unix(),
		"partitionKey": c.PartitionKey,
		"defaultTtl":   c.DefaultTTL,
		"indexingPolicy": map[string]any{
			"indexingMode":  "consistent",
			"automatic":     true,
			"includedPaths": []map[string]any{{"path": "/*"}},
			"excludedPaths": []map[string]any{{"path": `/"_etag"/?`}},
		},
		"_docs":      "docs/",
		"_sprocs":    "sprocs/",
		"_triggers":  "triggers/",
		"_udfs":      "udfs/",
		"_conflicts": "conflicts/",
	}
}

func splitPathSegments(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func readBoundedBody(r *http.Request, limit int64) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, nil
	}
	limited := io.LimitReader(r.Body, limit+1)
	b, err := io.ReadAll(limited)
	if err != nil {
		return nil, badRequestErr("Failed reading request body")
	}
	if int64(len(b)) > limit {
		return nil, payloadTooLargeErr("Request payload exceeds maximum allowed size")
	}
	return b, nil
}

func peekJSONStringField(r *http.Request, field string) string {
	if r == nil || r.Body == nil {
		return ""
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, 256<<10))
	if err != nil {
		return ""
	}
	_ = r.Body.Close()
	r.Body = io.NopCloser(strings.NewReader(string(b)))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(string(b))), nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) == nil {
		if v, ok := m[field].(string); ok {
			return v
		}
	}
	return ""
}

func decodeJSONMapPreserveInts(body []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var payload map[string]any
	if err := dec.Decode(&payload); err != nil {
		return nil, err
	}
	if payload == nil {
		return nil, errors.New("expected JSON object")
	}
	norm, _ := normalizeJSONNumbers(payload).(map[string]any)
	return norm, nil
}

func normalizeJSONNumbers(v any) any {
	switch tv := v.(type) {
	case json.Number:
		s := tv.String()
		if !strings.ContainsAny(s, ".eE") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return iv
			}
		}
		if fv, err := tv.Float64(); err == nil {
			return fv
		}
		return s
	case map[string]any:
		for k, val := range tv {
			tv[k] = normalizeJSONNumbers(val)
		}
		return tv
	case []any:
		for i, val := range tv {
			tv[i] = normalizeJSONNumbers(val)
		}
		return tv
	default:
		return v
	}
}
