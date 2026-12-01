package cosmos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type tableBatchOp struct {
	method    string
	table     string
	pk        string
	rk        string
	hasKey    bool
	ifMatch   string
	contentID string
	body      map[string]any
}

type tableBatchSubResp struct {
	contentID string
	status    int
	statusTxt string
	etag      string
	body      []byte
}

func (h *Handler) handleTableBatch(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	ct := r.Header.Get("Content-Type")
	_, params, err := mime.ParseMediaType(ct)
	if err != nil || strings.TrimSpace(params["boundary"]) == "" {
		return tableError(http.StatusBadRequest, "InvalidInput", "Missing multipart/mixed boundary in Content-Type")
	}
	outerBoundary := params["boundary"]

	rawBody, err := readBoundedBody(r, 4*1024*1024)
	if err != nil {
		return err
	}

	ops, err := parseTableBatchParts(rawBody, outerBoundary)
	if err != nil {
		return tableError(http.StatusBadRequest, "InvalidInput", err.Error())
	}
	if len(ops) == 0 {
		return tableError(http.StatusBadRequest, "InvalidInput", "Empty $batch request")
	}
	if len(ops) > MaxBatchOperations {
		return tableError(http.StatusBadRequest, "InvalidInput", fmt.Sprintf("$batch exceeds maximum of %d operations", MaxBatchOperations))
	}

	// Enforce single table & single PartitionKey across all operations in changeset.
	var batchPK string
	for i, op := range ops {
		if !h.catalog.TableExists(op.table) {
			return tableError(http.StatusNotFound, "TableNotFound", fmt.Sprintf("Table %q does not exist", op.table))
		}
		if i == 0 {
			batchPK = op.pk
		} else if op.pk != batchPK {
			return tableError(http.StatusBadRequest, "InvalidInput", "All operations in an Entity Group Transaction ($batch) must share the same PartitionKey")
		}
	}

	resps := make([]tableBatchSubResp, len(ops))
	start := time.Now()
	err = h.store.RunTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		now := time.Now().UTC()
		for i, op := range ops {
			docID := tableEntityDocID(op.pk, op.rk)
			switch op.method {
			case http.MethodPost:
				fields := cloneMapAny(op.body)
				fields["PartitionKey"] = op.pk
				fields["RowKey"] = op.rk
				fields["Timestamp"] = now.Format(time.RFC3339Nano)
				doc := &nosqlstore.Document{
					Collection: op.table,
					ID:         docID,
					Fields:     fields,
				}
				if err := tx.Set(tctx, doc, nosqlstore.Precondition{MustNotExist: true}); err != nil {
					return err
				}
				etag := protocol.FormatAzureETag(now.UnixNano())
				enriched := enrichODataEntity(r, op.table, fields, etag)
				b, _ := json.Marshal(enriched)
				resps[i] = tableBatchSubResp{
					contentID: op.contentID,
					status:    http.StatusCreated,
					statusTxt: "Created",
					etag:      etag,
					body:      b,
				}
			case http.MethodPut, http.MethodPatch, "MERGE":
				merge := op.method != http.MethodPut
				existing, gerr := tx.Get(tctx, op.table, docID)
				exists := gerr == nil
				if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
					return gerr
				}
				precond, perr := checkTableIfMatch(op.ifMatch, existing)
				if perr != nil {
					return perr
				}
				var next map[string]any
				if merge && exists {
					next = cloneMapAny(existing.Fields)
					for k, v := range op.body {
						next[k] = cloneValue(v)
					}
				} else {
					next = cloneMapAny(op.body)
				}
				next["PartitionKey"] = op.pk
				next["RowKey"] = op.rk
				next["Timestamp"] = now.Format(time.RFC3339Nano)
				doc := &nosqlstore.Document{
					Collection: op.table,
					ID:         docID,
					Fields:     next,
				}
				if err := tx.Set(tctx, doc, precond); err != nil {
					return err
				}
				resps[i] = tableBatchSubResp{
					contentID: op.contentID,
					status:    http.StatusNoContent,
					statusTxt: "No Content",
					etag:      protocol.FormatAzureETag(now.UnixNano()),
				}
			case http.MethodDelete:
				existing, gerr := tx.Get(tctx, op.table, docID)
				if gerr != nil {
					return gerr
				}
				precond, perr := checkTableIfMatch(op.ifMatch, existing)
				if perr != nil {
					return perr
				}
				if err := tx.Delete(tctx, op.table, docID, precond); err != nil {
					return err
				}
				resps[i] = tableBatchSubResp{
					contentID: op.contentID,
					status:    http.StatusNoContent,
					statusTxt: "No Content",
				}
			default:
				return tableError(http.StatusBadRequest, "InvalidHttpVerb", "Unsupported batch sub-request method "+op.method)
			}
		}
		return nil
	})
	h.observeBackend(ctx, "SubmitTransactionBatch", start)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrAlreadyExists) {
			return tableError(http.StatusConflict, "EntityAlreadyExists", "The specified entity already exists.")
		}
		if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
			return tableError(http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", "The update condition specified in the request was not satisfied.")
		}
		if errors.Is(err, nosqlstore.ErrNotFound) {
			return tableError(http.StatusNotFound, "ResourceNotFound", "The specified resource does not exist.")
		}
		return err
	}

	// Refresh exact committed ETags.
	for i, op := range ops {
		if resps[i].status == http.StatusCreated || resps[i].status == http.StatusNoContent {
			if op.method != http.MethodDelete {
				if committed, gerr := h.store.Get(ctx, op.table, tableEntityDocID(op.pk, op.rk)); gerr == nil && committed != nil {
					resps[i].etag = formatTableETag(committed)
				}
			}
		}
	}

	batchBoundary := "batchresponse_" + uuid.NewString()
	csBoundary := "changesetresponse_" + uuid.NewString()
	var buf bytes.Buffer
	buf.WriteString("--" + batchBoundary + "\r\n")
	buf.WriteString("Content-Type: multipart/mixed; boundary=" + csBoundary + "\r\n\r\n")
	for _, sr := range resps {
		buf.WriteString("--" + csBoundary + "\r\n")
		buf.WriteString("Content-Type: application/http\r\n")
		buf.WriteString("Content-Transfer-Encoding: binary\r\n")
		if sr.contentID != "" {
			buf.WriteString("Content-ID: " + sr.contentID + "\r\n")
		}
		buf.WriteString("\r\n")
		fmt.Fprintf(&buf, "HTTP/1.1 %d %s\r\n", sr.status, sr.statusTxt)
		if sr.etag != "" {
			buf.WriteString("ETag: " + sr.etag + "\r\n")
		}
		if len(sr.body) > 0 {
			buf.WriteString("Content-Type: " + protocol.ContentTypeAzureODataMinimal + "\r\n")
			buf.WriteString("Content-Length: " + strconv.Itoa(len(sr.body)) + "\r\n")
		}
		buf.WriteString("\r\n")
		if len(sr.body) > 0 {
			buf.Write(sr.body)
		}
		buf.WriteString("\r\n")
	}
	buf.WriteString("--" + csBoundary + "--\r\n")
	buf.WriteString("--" + batchBoundary + "--\r\n")

	_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, protocol.AzureHeaderOptions{})
	w.Header().Set("Content-Type", "multipart/mixed; boundary="+batchBoundary)
	w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
	w.WriteHeader(http.StatusAccepted)
	_, err = w.Write(buf.Bytes())
	return err
}

func parseTableBatchParts(raw []byte, boundary string) ([]tableBatchOp, error) {
	// Normalize LF to CRLF for tolerant parsing.
	normalized := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
	delim := []byte("--" + boundary)
	chunks := bytes.Split(normalized, delim)
	var ops []tableBatchOp

	for _, chunk := range chunks[1:] {
		if bytes.HasPrefix(chunk, []byte("--")) {
			break
		}
		chunk = bytes.TrimLeft(chunk, "\n")
		if len(chunk) == 0 {
			continue
		}
		sep := bytes.Index(chunk, []byte("\n\n"))
		if sep < 0 {
			continue
		}
		hdrBlock := string(chunk[:sep])
		bodyPart := bytes.TrimSuffix(chunk[sep+2:], []byte("\n"))

		partCT := ""
		contentID := ""
		for _, line := range strings.Split(hdrBlock, "\n") {
			k, v, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(k)) {
			case "content-type":
				partCT = strings.TrimSpace(v)
			case "content-id":
				contentID = strings.TrimSpace(v)
			}
		}

		if mt, mp, err := mime.ParseMediaType(partCT); err == nil && strings.HasPrefix(strings.ToLower(mt), "multipart/") {
			innerBoundary := mp["boundary"]
			if innerBoundary == "" {
				return nil, fmt.Errorf("nested multipart missing boundary")
			}
			subOps, err := parseTableBatchParts(bodyPart, innerBoundary)
			if err != nil {
				return nil, err
			}
			ops = append(ops, subOps...)
			continue
		}

		if strings.Contains(strings.ToLower(partCT), "application/http") {
			op, err := parseHTTPSubRequest(bodyPart, contentID)
			if err != nil {
				return nil, err
			}
			ops = append(ops, op)
		}
	}
	return ops, nil
}

func parseHTTPSubRequest(blob []byte, contentID string) (tableBatchOp, error) {
	sep := bytes.Index(blob, []byte("\n\n"))
	var headBytes, bodyBytes []byte
	if sep >= 0 {
		headBytes = blob[:sep]
		bodyBytes = bytes.TrimSpace(blob[sep+2:])
	} else {
		headBytes = blob
	}
	lines := strings.Split(string(headBytes), "\n")
	if len(lines) == 0 {
		return tableBatchOp{}, fmt.Errorf("empty application/http sub-request")
	}
	reqLine := strings.Fields(strings.TrimSpace(lines[0]))
	if len(reqLine) < 2 {
		return tableBatchOp{}, fmt.Errorf("malformed HTTP request line %q", lines[0])
	}
	method := strings.ToUpper(reqLine[0])
	targetURL := reqLine[1]
	parsedURL, err := url.Parse(targetURL)
	if err != nil {
		return tableBatchOp{}, fmt.Errorf("invalid sub-request URL %q", targetURL)
	}

	_, _, tbl, pk, rk, hasKey, ok := parseTablePath(parsedURL.Path)
	if !ok || tbl == "" {
		return tableBatchOp{}, fmt.Errorf("invalid Azure Table path %q in batch", parsedURL.Path)
	}

	var ifMatch string
	for _, hl := range lines[1:] {
		k, v, has := strings.Cut(hl, ":")
		if !has {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(k), "if-match") {
			ifMatch = strings.TrimSpace(v)
		}
	}

	var bodyMap map[string]any
	if len(bodyBytes) > 0 {
		if err := json.Unmarshal(bodyBytes, &bodyMap); err != nil {
			return tableBatchOp{}, fmt.Errorf("invalid JSON body in batch sub-request: %w", err)
		}
	}
	if !hasKey && bodyMap != nil {
		if p, ok := bodyMap["PartitionKey"].(string); ok {
			pk = p
		}
		if r, ok := bodyMap["RowKey"].(string); ok {
			rk = r
		}
	}
	if pk == "" || rk == "" {
		return tableBatchOp{}, fmt.Errorf("batch sub-request missing PartitionKey or RowKey")
	}

	return tableBatchOp{
		method:    method,
		table:     tbl,
		pk:        pk,
		rk:        rk,
		hasKey:    hasKey,
		ifMatch:   ifMatch,
		contentID: contentID,
		body:      bodyMap,
	}, nil
}
