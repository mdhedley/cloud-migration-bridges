package cosmos

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxTablePageSize = 1000

func stripTablePrefix(path string) string {
	if strings.HasPrefix(path, "/bridge/") {
		return strings.TrimPrefix(path, "/bridge")
	}
	if path == "/bridge" {
		return "/"
	}
	return path
}

// parseTablePath splits an Azure Table OData path into:
// - isBatch: true for /$batch
// - isTablesMeta: true for /Tables or /Tables('...')
// - tableName, partitionKey, rowKey, hasKeyParens
func parseTablePath(rawPath string) (isBatch bool, isTablesMeta bool, tableName string, pk string, rk string, hasKey bool, ok bool) {
	p := stripTablePrefix(rawPath)
	if p == "/$batch" {
		return true, false, "", "", "", false, true
	}
	trimmed := strings.TrimPrefix(p, "/")
	if trimmed == "" {
		return false, false, "", "", "", false, false
	}

	if trimmed == "Tables" || trimmed == "Tables()" {
		return false, true, "", "", "", false, true
	}
	if strings.HasPrefix(trimmed, "Tables(") && strings.HasSuffix(trimmed, ")") {
		inner := strings.TrimSuffix(strings.TrimPrefix(trimmed, "Tables("), ")")
		inner = strings.TrimSpace(inner)
		if strings.HasPrefix(inner, "'") && strings.HasSuffix(inner, "'") && len(inner) >= 2 {
			tbl := strings.ReplaceAll(inner[1:len(inner)-1], "''", "'")
			return false, true, tbl, "", "", false, true
		}
		return false, true, inner, "", "", false, true
	}

	if idx := strings.IndexByte(trimmed, '('); idx >= 0 && strings.HasSuffix(trimmed, ")") {
		tbl := trimmed[:idx]
		inner := strings.TrimSpace(trimmed[idx+1 : len(trimmed)-1])
		if inner == "" {
			return false, false, tbl, "", "", false, true
		}
		pkVal, rkVal, err := parseODataEntityKeys(inner)
		if err != nil {
			return false, false, tbl, "", "", false, false
		}
		return false, false, tbl, pkVal, rkVal, true, true
	}

	if !strings.Contains(trimmed, "/") {
		return false, false, trimmed, "", "", false, true
	}
	return false, false, "", "", "", false, false
}

func parseODataEntityKeys(inner string) (pk, rk string, err error) {
	var parts []string
	var cur strings.Builder
	inQuote := false
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\'' {
			if inQuote && i+1 < len(inner) && inner[i+1] == '\'' {
				cur.WriteString("''")
				i++
				continue
			}
			inQuote = !inQuote
			cur.WriteByte(c)
			continue
		}
		if c == ',' && !inQuote {
			parts = append(parts, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	parts = append(parts, cur.String())

	for _, part := range parts {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		keyName := strings.TrimSpace(k)
		valRaw := strings.TrimSpace(v)
		if strings.HasPrefix(valRaw, "'") && strings.HasSuffix(valRaw, "'") && len(valRaw) >= 2 {
			valRaw = strings.ReplaceAll(valRaw[1:len(valRaw)-1], "''", "'")
		}
		switch strings.ToLower(keyName) {
		case "partitionkey":
			pk = valRaw
		case "rowkey":
			rk = valRaw
		}
	}
	if pk == "" && rk == "" {
		return "", "", fmt.Errorf("missing PartitionKey/RowKey")
	}
	return pk, rk, nil
}

func tableEntityDocID(pk, rk string) string {
	return nosqlstore.CompositeDocID(
		nosqlstore.EncodeDocKeyComponent(pk),
		nosqlstore.EncodeOrderedStringKey(rk),
	)
}

func tableError(status int, code, msg string) error {
	return &errmap.DomainError{
		Kind:       kindForHTTP(status),
		Code:       code,
		HTTPStatus: status,
		Message:    msg,
	}
}

func kindForHTTP(status int) errmap.ErrorKind {
	switch status {
	case http.StatusNotFound:
		return errmap.KindNotFound
	case http.StatusConflict:
		return errmap.KindAlreadyExists
	case http.StatusPreconditionFailed:
		return errmap.KindConditionalCheckFailed
	case http.StatusBadRequest:
		return errmap.KindInvalidArgument
	default:
		return errmap.KindInternal
	}
}

func (h *Handler) handleTableREST(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	isBatch, isTablesMeta, tbl, pk, rk, hasKey, ok := parseTablePath(r.URL.Path)
	if !ok {
		return tableError(http.StatusBadRequest, "InvalidUri", "Invalid Azure Table OData path")
	}

	if isBatch {
		if r.Method != http.MethodPost {
			return tableError(http.StatusMethodNotAllowed, "InvalidHttpVerb", "/$batch requires POST")
		}
		return h.handleTableBatch(ctx, w, r)
	}

	if isTablesMeta {
		return h.handleTablesMetadata(ctx, w, r, tbl)
	}

	if !h.catalog.TableExists(tbl) {
		return &errmap.DomainError{
			Kind:       errmap.KindContainerNotFound,
			Code:       "TableNotFound",
			HTTPStatus: http.StatusNotFound,
			Message:    fmt.Sprintf("The table specified does not exist: %q", tbl),
		}
	}

	if hasKey {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			return h.handleTableGetEntity(ctx, w, r, tbl, pk, rk)
		case http.MethodPut:
			return h.handleTablePutEntity(ctx, w, r, tbl, pk, rk, false)
		case http.MethodPatch, "MERGE":
			return h.handleTablePutEntity(ctx, w, r, tbl, pk, rk, true)
		case http.MethodDelete:
			return h.handleTableDeleteEntity(ctx, w, r, tbl, pk, rk)
		default:
			return tableError(http.StatusMethodNotAllowed, "InvalidHttpVerb", "Unsupported HTTP verb for entity")
		}
	}

	switch r.Method {
	case http.MethodPost:
		return h.handleTableInsertEntity(ctx, w, r, tbl)
	case http.MethodGet, http.MethodHead:
		return h.handleTableQueryEntities(ctx, w, r, tbl)
	default:
		return tableError(http.StatusMethodNotAllowed, "InvalidHttpVerb", "Unsupported HTTP verb for table")
	}
}

func (h *Handler) handleTablesMetadata(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl string) error {
	switch r.Method {
	case http.MethodGet:
		if tbl != "" {
			if !h.catalog.TableExists(tbl) {
				return tableError(http.StatusNotFound, "TableNotFound", fmt.Sprintf("Table %q not found", tbl))
			}
			return protocol.WriteAzureJSONResponse(w, r, http.StatusOK, protocol.ContentTypeAzureODataMinimal, map[string]any{
				"odata.metadata": fmt.Sprintf("http://%s/$metadata#Tables/@Element", r.Host),
				"TableName":      tbl,
			}, protocol.AzureHeaderOptions{})
		}
		list := h.catalog.ListTables()
		vals := make([]map[string]any, 0, len(list))
		for _, t := range list {
			vals = append(vals, map[string]any{"TableName": t.Name})
		}
		return protocol.WriteAzureJSONResponse(w, r, http.StatusOK, protocol.ContentTypeAzureODataMinimal, map[string]any{
			"odata.metadata": fmt.Sprintf("http://%s/$metadata#Tables", r.Host),
			"value":          vals,
		}, protocol.AzureHeaderOptions{})

	case http.MethodPost:
		body, err := readBoundedBody(r, 1<<20)
		if err != nil {
			return err
		}
		var req struct {
			TableName string `json:"TableName"`
		}
		if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.TableName) == "" {
			return tableError(http.StatusBadRequest, "InvalidInput", "TableName is required")
		}
		t := h.catalog.EnsureTable(strings.TrimSpace(req.TableName))
		_ = h.store.EnsureCollection(ctx, t.Name)
		return protocol.WriteAzureJSONResponse(w, r, http.StatusCreated, protocol.ContentTypeAzureODataMinimal, map[string]any{
			"odata.metadata": fmt.Sprintf("http://%s/$metadata#Tables/@Element", r.Host),
			"TableName":      t.Name,
		}, protocol.AzureHeaderOptions{})

	case http.MethodDelete:
		if tbl == "" {
			return tableError(http.StatusBadRequest, "InvalidUri", "Table name required")
		}
		if !h.catalog.DeleteTable(tbl) {
			return tableError(http.StatusNotFound, "TableNotFound", fmt.Sprintf("Table %q not found", tbl))
		}
		_ = h.store.DeleteCollection(ctx, tbl)
		return protocol.WriteAzureJSONResponse(w, r, http.StatusNoContent, "", nil, protocol.AzureHeaderOptions{})

	default:
		return tableError(http.StatusMethodNotAllowed, "InvalidHttpVerb", "Unsupported HTTP verb on /Tables")
	}
}

func (h *Handler) handleTableInsertEntity(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl string) error {
	body, err := readBoundedBody(r, MaxCosmosItemBytes)
	if err != nil {
		return err
	}
	entity, err := decodeJSONMapPreserveInts(body)
	if err != nil {
		return tableError(http.StatusBadRequest, "InvalidInput", "Invalid JSON entity payload")
	}
	pk, _ := entity["PartitionKey"].(string)
	rk, _ := entity["RowKey"].(string)
	if pk == "" && entity["PartitionKey"] == nil {
		return tableError(http.StatusBadRequest, "PropertiesNeedValue", "PartitionKey is required")
	}
	if rk == "" && entity["RowKey"] == nil {
		return tableError(http.StatusBadRequest, "PropertiesNeedValue", "RowKey is required")
	}

	now := time.Now().UTC()
	entity["PartitionKey"] = pk
	entity["RowKey"] = rk
	entity["Timestamp"] = now.Format(time.RFC3339Nano)

	doc := &nosqlstore.Document{
		Collection: tbl,
		ID:         tableEntityDocID(pk, rk),
		Fields:     entity,
	}
	start := time.Now()
	saved, err := h.store.Put(ctx, doc, nosqlstore.Precondition{MustNotExist: true})
	h.observeBackend(ctx, "InsertEntity", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrAlreadyExists) {
			return tableError(http.StatusConflict, "EntityAlreadyExists", "The specified entity already exists.")
		}
		return err
	}

	etag := formatTableETag(saved)
	out := enrichODataEntity(r, tbl, saved.Fields, etag)
	return protocol.WriteAzureJSONResponse(w, r, http.StatusCreated, protocol.ContentTypeAzureODataMinimal, out, protocol.AzureHeaderOptions{ETag: etag})
}

func (h *Handler) handleTableGetEntity(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl, pk, rk string) error {
	start := time.Now()
	doc, err := h.store.Get(ctx, tbl, tableEntityDocID(pk, rk))
	h.observeBackend(ctx, "GetEntity", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrNotFound) {
			return tableError(http.StatusNotFound, "ResourceNotFound", "The specified resource does not exist.")
		}
		return err
	}
	fields := doc.Fields
	if sel := strings.TrimSpace(r.URL.Query().Get("$select")); sel != "" {
		fields = applyODataSelect(fields, sel)
	}
	etag := formatTableETag(doc)
	out := enrichODataEntity(r, tbl, fields, etag)
	return protocol.WriteAzureJSONResponse(w, r, http.StatusOK, protocol.ContentTypeAzureODataMinimal, out, protocol.AzureHeaderOptions{ETag: etag})
}

func (h *Handler) handleTablePutEntity(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl, pk, rk string, merge bool) error {
	body, err := readBoundedBody(r, MaxCosmosItemBytes)
	if err != nil {
		return err
	}
	incoming, err := decodeJSONMapPreserveInts(body)
	if err != nil {
		return tableError(http.StatusBadRequest, "InvalidInput", "Invalid JSON entity payload")
	}

	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	var savedDoc *nosqlstore.Document
	start := time.Now()
	err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		docID := tableEntityDocID(pk, rk)
		existing, gerr := tx.Get(tctx, tbl, docID)
		exists := gerr == nil
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}

		precond, perr := checkTableIfMatch(ifMatch, existing)
		if perr != nil {
			return perr
		}

		now := time.Now().UTC()
		var nextFields map[string]any
		if merge && exists {
			nextFields = cloneMapAny(existing.Fields)
			for k, v := range incoming {
				nextFields[k] = cloneValue(v)
			}
		} else {
			nextFields = cloneMapAny(incoming)
		}
		nextFields["PartitionKey"] = pk
		nextFields["RowKey"] = rk
		nextFields["Timestamp"] = now.Format(time.RFC3339Nano)

		newDoc := &nosqlstore.Document{
			Collection: tbl,
			ID:         docID,
			Fields:     nextFields,
		}
		if err := tx.Set(tctx, newDoc, precond); err != nil {
			return err
		}
		savedDoc = newDoc
		return nil
	})
	h.observeBackend(ctx, "UpdateEntity", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return tableError(http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", "The update condition specified in the request was not satisfied.")
		}
		return err
	}

	// Fetch committed timestamp for exact ETag.
	if committed, gerr := h.store.Get(ctx, tbl, savedDoc.ID); gerr == nil && committed != nil {
		savedDoc = committed
	}
	etag := formatTableETag(savedDoc)
	return protocol.WriteAzureJSONResponse(w, r, http.StatusNoContent, "", nil, protocol.AzureHeaderOptions{ETag: etag})
}

func (h *Handler) handleTableDeleteEntity(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl, pk, rk string) error {
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	if ifMatch == "" {
		return tableError(http.StatusBadRequest, "MissingRequiredHeader", "If-Match header is required for DeleteEntity")
	}

	start := time.Now()
	err := h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		docID := tableEntityDocID(pk, rk)
		existing, gerr := tx.Get(tctx, tbl, docID)
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				return tableError(http.StatusNotFound, "ResourceNotFound", "The specified resource does not exist.")
			}
			return gerr
		}
		precond, perr := checkTableIfMatch(ifMatch, existing)
		if perr != nil {
			return perr
		}
		return tx.Delete(tctx, tbl, docID, precond)
	})
	h.observeBackend(ctx, "DeleteEntity", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return tableError(http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", "The update condition specified in the request was not satisfied.")
		}
		return err
	}
	return protocol.WriteAzureJSONResponse(w, r, http.StatusNoContent, "", nil, protocol.AzureHeaderOptions{})
}

func (h *Handler) handleTableQueryEntities(ctx context.Context, w http.ResponseWriter, r *http.Request, tbl string) error {
	q := r.URL.Query()
	filterRaw := strings.TrimSpace(q.Get("$filter"))
	selectRaw := strings.TrimSpace(q.Get("$select"))
	top := maxTablePageSize
	if topRaw := strings.TrimSpace(q.Get("$top")); topRaw != "" {
		n, err := strconv.Atoi(topRaw)
		if err != nil || n <= 0 {
			return tableError(http.StatusBadRequest, "InvalidInput", "Invalid $top query parameter")
		}
		if n < top {
			top = n
		}
	}

	var filterExpr odataExpr
	if filterRaw != "" {
		var err error
		filterExpr, err = parseODataFilter(filterRaw)
		if err != nil {
			msg := "Invalid $filter expression: " + err.Error()
			domErr := &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Origin:     errmap.OriginBridgeSemanticStrict,
				Code:       "InvalidInput",
				HTTPStatus: http.StatusBadRequest,
				Message:    msg,
				ExtraHeaders: map[string]string{
					errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
				},
				Cause: err,
			}
			if h.semantics != nil {
				return h.semantics.Check(ctx, "table.invalid_odata_filter", "QueryEntities", msg, domErr)
			}
			return domErr
		}
	}

	nextPK := q.Get("NextPartitionKey")
	nextRK := q.Get("NextRowKey")

	plan := planTableODataPushdown(tbl, filterExpr, nextPK, nextRK, h.effectiveMaxScanDocs())

	var (
		qStats   nosqlstore.QueryStats
		sawStats bool
	)
	qCtx := nosqlstore.WithQueryObserver(ctx, func(st nosqlstore.QueryStats) {
		qStats = st
		sawStats = true
	})

	start := time.Now()
	docs, _, err := nosqlstore.QueryFallback(qCtx, h.store, plan.query)
	h.observeBackend(ctx, "QueryEntities", start)
	h.recordNoSQLQueryMetrics(plan, qStats, sawStats, len(docs), err)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrScanLimitExceeded) {
			return h.checkScanLimitExceeded(ctx, "QueryEntities", err)
		}
		return err
	}
	if plan.supplementalXRange != nil {
		xQuery := nosqlstore.StructuredQuery{
			Collection:  tbl,
			KeyRange:    *plan.supplementalXRange,
			Filters:     plan.query.Filters,
			MaxScanDocs: plan.query.MaxScanDocs,
		}
		xDocs, _, xerr := nosqlstore.QueryFallback(ctx, h.store, xQuery)
		if xerr != nil {
			if errors.Is(xerr, nosqlstore.ErrScanLimitExceeded) {
				return h.checkScanLimitExceeded(ctx, "QueryEntities", xerr)
			}
			return xerr
		}
		if len(xDocs) > 0 {
			seen := make(map[string]struct{}, len(docs))
			for _, d := range docs {
				seen[d.ID] = struct{}{}
			}
			for _, d := range xDocs {
				if _, dup := seen[d.ID]; !dup {
					docs = append(docs, d)
					seen[d.ID] = struct{}{}
				}
			}
		}
	}

	sort.Slice(docs, func(i, j int) bool {
		pki, _ := docs[i].Fields["PartitionKey"].(string)
		pkj, _ := docs[j].Fields["PartitionKey"].(string)
		if pki != pkj {
			return pki < pkj
		}
		rki, _ := docs[i].Fields["RowKey"].(string)
		rkj, _ := docs[j].Fields["RowKey"].(string)
		return rki < rkj
	})

	// If StartAfter was specified without exact docID match, skip <= (nextPK, nextRK)
	var matched []*nosqlstore.Document
	for _, doc := range docs {
		if nextPK != "" {
			dpk, _ := doc.Fields["PartitionKey"].(string)
			drk, _ := doc.Fields["RowKey"].(string)
			if dpk < nextPK || (dpk == nextPK && drk < nextRK) {
				continue
			}
		}
		if filterExpr != nil && !isTruthy(evalODataFilter(filterExpr, doc.Fields)) {
			continue
		}
		matched = append(matched, doc)
	}

	var hasMore bool
	var contPK, contRK string
	if len(matched) > top {
		hasMore = true
		nextDoc := matched[top]
		contPK, _ = nextDoc.Fields["PartitionKey"].(string)
		contRK, _ = nextDoc.Fields["RowKey"].(string)
		matched = matched[:top]
	}

	values := make([]map[string]any, 0, len(matched))
	for _, doc := range matched {
		fields := doc.Fields
		if selectRaw != "" {
			fields = applyODataSelect(fields, selectRaw)
		}
		item := cloneMapAny(fields)
		item["odata.etag"] = formatTableETag(doc)
		values = append(values, item)
	}

	if hasMore {
		w.Header().Set("x-ms-continuation-NextPartitionKey", contPK)
		w.Header().Set("x-ms-continuation-NextRowKey", contRK)
	}

	return protocol.WriteAzureJSONResponse(w, r, http.StatusOK, protocol.ContentTypeAzureODataMinimal, map[string]any{
		"odata.metadata": fmt.Sprintf("http://%s/$metadata#%s", r.Host, tbl),
		"value":          values,
	}, protocol.AzureHeaderOptions{})
}

func formatTableETag(doc *nosqlstore.Document) string {
	if doc == nil {
		return protocol.FormatAzureETag(1)
	}
	if doc.LSN > 0 {
		return protocol.FormatAzureETag(doc.LSN)
	}
	return protocol.FormatAzureETag(doc.UpdateTime.UTC().UnixNano())
}

func checkTableIfMatch(ifMatch string, existing *nosqlstore.Document) (nosqlstore.Precondition, error) {
	im := strings.TrimSpace(ifMatch)
	if im == "" {
		return nosqlstore.Precondition{}, nil
	}
	if im == "*" {
		if existing == nil {
			return nosqlstore.Precondition{}, tableError(http.StatusNotFound, "ResourceNotFound", "The specified resource does not exist.")
		}
		return nosqlstore.Precondition{MustExist: true}, nil
	}
	if existing == nil {
		return nosqlstore.Precondition{}, tableError(http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", "The update condition specified in the request was not satisfied.")
	}
	curETag := formatTableETag(existing)
	cleanIM := strings.TrimPrefix(im, "W/")
	cleanCur := strings.TrimPrefix(curETag, "W/")
	if cleanIM != cleanCur && strings.Trim(cleanIM, `"`) != strings.Trim(cleanCur, `"`) {
		return nosqlstore.Precondition{}, tableError(http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", "The update condition specified in the request was not satisfied.")
	}
	ut := existing.UpdateTime
	return nosqlstore.Precondition{MustExist: true, ExpectedUpdTime: &ut}, nil
}

func enrichODataEntity(r *http.Request, tbl string, fields map[string]any, etag string) map[string]any {
	out := cloneMapAny(fields)
	host := "127.0.0.1:8082"
	if r != nil && r.Host != "" {
		host = r.Host
	}
	out["odata.metadata"] = fmt.Sprintf("http://%s/$metadata#%s/@Element", host, url.PathEscape(tbl))
	out["odata.etag"] = etag
	return out
}

func applyODataSelect(fields map[string]any, sel string) map[string]any {
	cols := strings.Split(sel, ",")
	out := make(map[string]any, len(cols))
	for _, col := range cols {
		k := strings.TrimSpace(col)
		if k == "" {
			continue
		}
		if v, ok := fields[k]; ok {
			out[k] = cloneValue(v)
		}
	}
	return out
}

// --- OData $filter AST ---

type odataExpr interface {
	isODataExpr()
}

type odataLit struct{ val any }

func (odataLit) isODataExpr() {}

type odataBinaryLit []byte

type odataIdent struct{ name string }

func (odataIdent) isODataExpr() {}

type odataUnary struct {
	op   string
	expr odataExpr
}

func (odataUnary) isODataExpr() {}

type odataBinary struct {
	op    string
	left  odataExpr
	right odataExpr
}

func (odataBinary) isODataExpr() {}

type odataTok struct {
	kind string
	lit  string
}

type odataParser struct {
	toks []odataTok
	pos  int
}

func parseODataFilter(raw string) (odataExpr, error) {
	toks, err := tokenizeOData(raw)
	if err != nil {
		return nil, err
	}
	p := &odataParser{toks: toks}
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != "EOF" {
		return nil, fmt.Errorf("unexpected token %q", p.peek().lit)
	}
	return expr, nil
}

func tokenizeOData(s string) ([]odataTok, error) {
	var out []odataTok
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		if c == '(' || c == ')' {
			out = append(out, odataTok{string(c), string(c)})
			i++
			continue
		}
		if c == '\'' {
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						sb.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				sb.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal")
			}
			out = append(out, odataTok{"STR", sb.String()})
			continue
		}
		// Typed OData literals: datetime'...', guid'...', X'...', binary'...'
		if strings.HasPrefix(s[i:], "datetime'") || strings.HasPrefix(s[i:], "guid'") {
			q1 := strings.IndexByte(s[i:], '\'')
			rest := s[i+q1+1:]
			q2 := strings.IndexByte(rest, '\'')
			if q2 < 0 {
				return nil, fmt.Errorf("unterminated typed literal")
			}
			out = append(out, odataTok{"STR", rest[:q2]})
			i += q1 + 1 + q2 + 1
			continue
		}
		if strings.HasPrefix(s[i:], "X'") || strings.HasPrefix(s[i:], "x'") || strings.HasPrefix(s[i:], "binary'") {
			q1 := strings.IndexByte(s[i:], '\'')
			rest := s[i+q1+1:]
			q2 := strings.IndexByte(rest, '\'')
			if q2 < 0 {
				return nil, fmt.Errorf("unterminated binary literal")
			}
			out = append(out, odataTok{"BIN", rest[:q2]})
			i += q1 + 1 + q2 + 1
			continue
		}
		if (c >= '0' && c <= '9') || (c == '-' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9') {
			start := i
			if c == '-' {
				i++
			}
			for i < n && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			if i < n && s[i] == '.' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9' {
				i++
				for i < n && s[i] >= '0' && s[i] <= '9' {
					i++
				}
			}
			if i < n && (s[i] == 'L' || s[i] == 'l') {
				i++
			}
			out = append(out, odataTok{"NUM", s[start:i]})
			continue
		}
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentChar(s[i]) {
				i++
			}
			out = append(out, odataTok{"ID", s[start:i]})
			continue
		}
		return nil, fmt.Errorf("unexpected character %q", c)
	}
	out = append(out, odataTok{"EOF", ""})
	return out, nil
}

func (p *odataParser) peek() odataTok {
	if p.pos >= len(p.toks) {
		return odataTok{"EOF", ""}
	}
	return p.toks[p.pos]
}

func (p *odataParser) next() odataTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *odataParser) matchID(kw string) bool {
	t := p.peek()
	if t.kind == "ID" && strings.EqualFold(t.lit, kw) {
		p.pos++
		return true
	}
	return false
}

func (p *odataParser) parseOr() (odataExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchID("or") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = odataBinary{"or", left, right}
	}
	return left, nil
}

func (p *odataParser) parseAnd() (odataExpr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchID("and") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = odataBinary{"and", left, right}
	}
	return left, nil
}

func (p *odataParser) parseNot() (odataExpr, error) {
	if p.matchID("not") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return odataUnary{"not", e}, nil
	}
	return p.parseRel()
}

func (p *odataParser) parseRel() (odataExpr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for _, op := range []string{"eq", "ne", "gt", "ge", "lt", "le"} {
		if p.matchID(op) {
			right, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			return odataBinary{op, left, right}, nil
		}
	}
	return left, nil
}

func (p *odataParser) parsePrimary() (odataExpr, error) {
	t := p.next()
	switch t.kind {
	case "(":
		e, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != ")" {
			return nil, fmt.Errorf("expected ')'")
		}
		return e, nil
	case "STR":
		return odataLit{t.lit}, nil
	case "BIN":
		raw, err := hex.DecodeString(strings.TrimSpace(t.lit))
		if err != nil {
			return nil, fmt.Errorf("invalid binary literal %q: %w", t.lit, err)
		}
		return odataLit{odataBinaryLit(raw)}, nil
	case "NUM":
		s := strings.TrimRight(t.lit, "Ll")
		if !strings.Contains(s, ".") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return odataLit{iv}, nil
			}
		}
		fv, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return odataLit{fv}, nil
	case "ID":
		switch strings.ToLower(t.lit) {
		case "true":
			return odataLit{true}, nil
		case "false":
			return odataLit{false}, nil
		case "null":
			return odataLit{nil}, nil
		default:
			return odataIdent{t.lit}, nil
		}
	default:
		return nil, fmt.Errorf("unexpected token %q in $filter", t.lit)
	}
}

func evalODataFilter(expr odataExpr, fields map[string]any) any {
	switch e := expr.(type) {
	case odataLit:
		return e.val
	case odataIdent:
		if v, ok := fields[e.name]; ok {
			return v
		}
		return undefinedVal
	case odataUnary:
		if e.op == "not" {
			return !isTruthy(evalODataFilter(e.expr, fields))
		}
	case odataBinary:
		switch e.op {
		case "and":
			return isTruthy(evalODataFilter(e.left, fields)) && isTruthy(evalODataFilter(e.right, fields))
		case "or":
			return isTruthy(evalODataFilter(e.left, fields)) || isTruthy(evalODataFilter(e.right, fields))
		}
		lv := evalODataFilter(e.left, fields)
		rv := evalODataFilter(e.right, fields)
		if isUndefined(lv) || isUndefined(rv) {
			return false
		}
		switch e.op {
		case "eq":
			return odataValuesEqual(lv, rv)
		case "ne":
			return !odataValuesEqual(lv, rv)
		case "lt", "le", "gt", "ge":
			cmp, ok := compareSQLComparable(lv, rv)
			if !ok {
				return false
			}
			switch e.op {
			case "lt":
				return cmp < 0
			case "le":
				return cmp <= 0
			case "gt":
				return cmp > 0
			case "ge":
				return cmp >= 0
			}
		}
	}
	return false
}

func odataValuesEqual(lv, rv any) bool {
	if lb, ok := lv.(odataBinaryLit); ok {
		rb, okR := asODataBytes(rv)
		return okR && bytes.Equal(lb, rb)
	}
	if rb, ok := rv.(odataBinaryLit); ok {
		lb, okL := asODataBytes(lv)
		return okL && bytes.Equal(lb, rb)
	}
	return sqlValuesEqual(lv, rv)
}

func asODataBytes(v any) ([]byte, bool) {
	switch tv := v.(type) {
	case odataBinaryLit:
		return tv, true
	case []byte:
		return tv, true
	case string:
		b, err := base64.StdEncoding.DecodeString(tv)
		if err != nil {
			return nil, false
		}
		return b, true
	default:
		return nil, false
	}
}
