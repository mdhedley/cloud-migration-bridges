package cosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
)

const maxTablePageSize = 1000

func parseTablePath(rawPath string) (isBatch bool, isTablesMeta bool, tableName string, pk string, rk string, hasKey bool, ok bool) {
	return cosmoscore.ParseTablePath(rawPath)
}

func parseODataEntityKeys(inner string) (pk, rk string, err error) {
	return cosmoscore.ParseODataEntityKeys(inner)
}

func tableEntityDocID(pk, rk string) string {
	return cosmoscore.TableEntityDocID(pk, rk)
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
	return cosmoscore.ApplyODataSelect(fields, sel)
}

type odataExpr = cosmoscore.ODataExpr

func parseODataFilter(raw string) (odataExpr, error) {
	expr, qerr := cosmoscore.ParseODataFilter(raw)
	if qerr != nil {
		if cause := qerr.Unwrap(); cause != nil {
			return nil, cause
		}
		return nil, errors.New(qerr.Message)
	}
	return expr, nil
}

func evalODataFilter(expr odataExpr, fields map[string]any) any {
	return cosmoscore.EvalODataFilter(expr, fields)
}
