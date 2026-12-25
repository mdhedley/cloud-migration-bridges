package cosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const MaxBatchOperations = 100

// TransactionalBatchOp represents one operation inside a Cosmos TransactionalBatch.
type TransactionalBatchOp struct {
	OperationType string         `json:"operationType"`
	ID            string         `json:"id,omitempty"`
	IfMatch       string         `json:"ifMatch,omitempty"`
	ResourceBody  map[string]any `json:"resourceBody,omitempty"`
}

// TransactionalBatchResult represents one item response in the batch array.
type TransactionalBatchResult struct {
	StatusCode    int            `json:"statusCode"`
	SubStatusCode int            `json:"subStatusCode,omitempty"`
	ETag          string         `json:"eTag,omitempty"`
	RequestCharge float64        `json:"requestCharge,omitempty"`
	ResourceBody  map[string]any `json:"resourceBody,omitempty"`
}

type batchRollbackError struct {
	failedIdx    int
	failedStatus int
	results      []TransactionalBatchResult
}

func (e *batchRollbackError) Error() string {
	return fmt.Sprintf("transactional batch failed at index %d with status %d", e.failedIdx, e.failedStatus)
}

func (h *Handler) handleTransactionalBatch(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema, pkKey string, body []byte) error {
	var ops []TransactionalBatchOp
	if err := json.Unmarshal(body, &ops); err != nil {
		return badRequestErr("Invalid TransactionalBatch JSON array")
	}
	if len(ops) == 0 {
		return badRequestErr("TransactionalBatch must contain at least 1 operation")
	}
	if len(ops) > MaxBatchOperations {
		return badRequestErr(fmt.Sprintf("TransactionalBatch exceeds maximum of %d operations", MaxBatchOperations))
	}

	atomic := !strings.EqualFold(strings.TrimSpace(r.Header.Get("x-ms-cosmos-batch-atomic")), "false")
	results := make([]TransactionalBatchResult, len(ops))

	sortedIDs := make([]string, 0, len(ops))
	seenIDs := make(map[string]struct{}, len(ops))
	allReads := true
	for _, op := range ops {
		if strings.ToLower(strings.TrimSpace(op.OperationType)) != "read" {
			allReads = false
		}
		if docID := resolveBatchOpDocID(op); docID != "" {
			sid := CosmosDocID(pkKey, docID)
			if _, ok := seenIDs[sid]; !ok {
				seenIDs[sid] = struct{}{}
				sortedIDs = append(sortedIDs, sid)
			}
		}
	}
	sort.Strings(sortedIDs)

	var maxLSN int64
	start := time.Now()
	runTx := h.store.RunTx
	if allReads {
		runTx = func(c context.Context, fn func(context.Context, nosqlstore.Tx) error) error {
			return nosqlstore.RunReadOnlyTx(c, h.store, fn)
		}
	}
	err := runTx(ctx, func(tctx context.Context, tx nosqlstore.Tx) error {
		if _, gerr := nosqlstore.TxBatchGet(tctx, tx, schema.ID, sortedIDs); gerr != nil {
			if isTransientBatchTxErr(gerr) {
				return gerr
			}
		}
		now := time.Now().UTC()
		for i, op := range ops {
			res, opErr := h.execBatchOpInTx(tctx, tx, db, schema, pkKey, op, now)
			if opErr != nil {
				if isTransientBatchTxErr(opErr) {
					return opErr
				}
				status := statusFromError(opErr)
				if atomic {
					rb := make([]TransactionalBatchResult, len(ops))
					for j := range rb {
						if j == i {
							rb[j] = TransactionalBatchResult{StatusCode: status}
						} else {
							rb[j] = TransactionalBatchResult{StatusCode: http.StatusFailedDependency}
						}
					}
					return &batchRollbackError{
						failedIdx:    i,
						failedStatus: status,
						results:      rb,
					}
				}
				results[i] = TransactionalBatchResult{StatusCode: status}
				continue
			}
			results[i] = res
		}
		return nil
	})
	h.observeBackend(ctx, "TransactionalBatch", start)

	var rbErr *batchRollbackError
	if errors.As(err, &rbErr) {
		setCosmosHeaders(w.Header(), r, ComputeRequestCharge(len(body), true, len(ops)), FormatCosmosSessionToken(h.currentLSN()))
		w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
		return writeJSONWithStatus(w, r, rbErr.failedStatus, rbErr.results)
	}
	if err != nil {
		return err
	}

	// Refresh latest ETags / session token for committed mutated docs.
	refreshIDs := make([]string, 0, len(ops))
	seenRefresh := make(map[string]struct{}, len(ops))
	for i, op := range ops {
		opType := strings.ToLower(strings.TrimSpace(op.OperationType))
		if opType == "read" || opType == "delete" {
			continue
		}
		if results[i].StatusCode == http.StatusCreated || results[i].StatusCode == http.StatusOK {
			if docID := resolveBatchOpDocID(op); docID != "" {
				sid := CosmosDocID(pkKey, docID)
				if _, ok := seenRefresh[sid]; !ok {
					seenRefresh[sid] = struct{}{}
					refreshIDs = append(refreshIDs, sid)
				}
			}
		}
	}
	if len(refreshIDs) > 0 {
		if latestDocs, gerr := h.store.BatchGet(ctx, schema.ID, refreshIDs); gerr == nil {
			for i, op := range ops {
				opType := strings.ToLower(strings.TrimSpace(op.OperationType))
				if opType == "read" || opType == "delete" {
					continue
				}
				if results[i].StatusCode == http.StatusCreated || results[i].StatusCode == http.StatusOK {
					if docID := resolveBatchOpDocID(op); docID != "" {
						if latest := latestDocs[CosmosDocID(pkKey, docID)]; latest != nil {
							results[i].ETag = FormatCosmosETag(latest.UpdateTime)
							if latest.LSN > maxLSN {
								maxLSN = latest.LSN
							}
						}
					}
				}
			}
		}
	}
	if maxLSN == 0 {
		maxLSN = h.bumpLSN()
	} else {
		h.recordLSN(maxLSN)
	}

	setCosmosHeaders(w.Header(), r, ComputeRequestCharge(len(body), true, len(ops)), FormatCosmosSessionToken(maxLSN))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	return writeJSONWithStatus(w, r, http.StatusOK, results)
}

func resolveBatchOpDocID(op TransactionalBatchOp) string {
	if strings.TrimSpace(op.ID) != "" {
		return op.ID
	}
	if op.ResourceBody != nil {
		if id, ok := op.ResourceBody["id"].(string); ok {
			return id
		}
	}
	return ""
}

func (h *Handler) execBatchOpInTx(
	ctx context.Context,
	tx nosqlstore.Tx,
	db string,
	schema ContainerSchema,
	pkKey string,
	op TransactionalBatchOp,
	now time.Time,
) (TransactionalBatchResult, error) {
	opType := strings.ToLower(strings.TrimSpace(op.OperationType))
	docID := resolveBatchOpDocID(op)
	if docID == "" {
		return TransactionalBatchResult{}, badRequestErr("Batch operation missing document id")
	}
	storeID := CosmosDocID(pkKey, docID)

	switch opType {
	case "read":
		existing, err := tx.Get(ctx, schema.ID, storeID)
		if err != nil {
			if errors.Is(err, nosqlstore.ErrNotFound) {
				return TransactionalBatchResult{}, docNotFoundErr(docID)
			}
			return TransactionalBatchResult{}, err
		}
		decoded, err := DecodeCosmosDocument(ctx, h.store, tx, db, schema, existing)
		if err != nil {
			return TransactionalBatchResult{}, err
		}
		return TransactionalBatchResult{
			StatusCode:    http.StatusOK,
			ETag:          FormatCosmosETag(existing.UpdateTime),
			RequestCharge: 1.0,
			ResourceBody:  decoded,
		}, nil

	case "create":
		if op.ResourceBody == nil {
			return TransactionalBatchResult{}, badRequestErr("Create operation missing resourceBody")
		}
		doc, overflow, err := EncodeCosmosDocument(schema, pkKey, op.ResourceBody, h.schemaMode, h.overflowMode, h.strictLimit, now)
		if err != nil {
			return TransactionalBatchResult{}, err
		}
		if err := SaveCosmosDocWithOverflow(ctx, tx, doc, overflow, nosqlstore.Precondition{MustNotExist: true}); err != nil {
			if errors.Is(err, nosqlstore.ErrAlreadyExists) {
				return TransactionalBatchResult{}, conflictErr("Entity already exists")
			}
			return TransactionalBatchResult{}, err
		}
		return TransactionalBatchResult{
			StatusCode:    http.StatusCreated,
			ETag:          FormatCosmosETag(now),
			RequestCharge: 5.0,
		}, nil

	case "upsert":
		if op.ResourceBody == nil {
			return TransactionalBatchResult{}, badRequestErr("Upsert operation missing resourceBody")
		}
		existing, gerr := tx.Get(ctx, schema.ID, storeID)
		existed := gerr == nil
		var precond nosqlstore.Precondition
		if strings.TrimSpace(op.IfMatch) != "" {
			var cerr error
			precond, cerr = CheckIfMatch(op.IfMatch, existing)
			if cerr != nil {
				return TransactionalBatchResult{}, cerr
			}
		}
		doc, overflow, err := EncodeCosmosDocument(schema, pkKey, op.ResourceBody, h.schemaMode, h.overflowMode, h.strictLimit, now)
		if err != nil {
			return TransactionalBatchResult{}, err
		}
		if err := SaveCosmosDocWithOverflow(ctx, tx, doc, overflow, precond); err != nil {
			if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
				return TransactionalBatchResult{}, preconditionFailedErr("Precondition failed")
			}
			return TransactionalBatchResult{}, err
		}
		st := http.StatusCreated
		if existed {
			st = http.StatusOK
		}
		return TransactionalBatchResult{
			StatusCode:    st,
			ETag:          FormatCosmosETag(now),
			RequestCharge: 5.0,
		}, nil

	case "replace":
		if op.ResourceBody == nil {
			return TransactionalBatchResult{}, badRequestErr("Replace operation missing resourceBody")
		}
		existing, gerr := tx.Get(ctx, schema.ID, storeID)
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				return TransactionalBatchResult{}, docNotFoundErr(docID)
			}
			return TransactionalBatchResult{}, gerr
		}
		precond, cerr := CheckIfMatch(op.IfMatch, existing)
		if cerr != nil {
			return TransactionalBatchResult{}, cerr
		}
		doc, overflow, err := EncodeCosmosDocument(schema, pkKey, op.ResourceBody, h.schemaMode, h.overflowMode, h.strictLimit, now)
		if err != nil {
			return TransactionalBatchResult{}, err
		}
		if err := SaveCosmosDocWithOverflow(ctx, tx, doc, overflow, precond); err != nil {
			if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
				return TransactionalBatchResult{}, preconditionFailedErr("Precondition failed")
			}
			return TransactionalBatchResult{}, err
		}
		return TransactionalBatchResult{
			StatusCode:    http.StatusOK,
			ETag:          FormatCosmosETag(now),
			RequestCharge: 5.0,
		}, nil

	case "patch":
		existing, gerr := tx.Get(ctx, schema.ID, storeID)
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				return TransactionalBatchResult{}, docNotFoundErr(docID)
			}
			return TransactionalBatchResult{}, gerr
		}
		precond, cerr := CheckIfMatch(op.IfMatch, existing)
		if cerr != nil {
			return TransactionalBatchResult{}, cerr
		}
		decoded, derr := DecodeCosmosDocument(ctx, h.store, tx, db, schema, existing)
		if derr != nil {
			return TransactionalBatchResult{}, derr
		}
		rawPatch, _ := json.Marshal(op.ResourceBody)
		var patchReq PatchRequest
		if err := json.Unmarshal(rawPatch, &patchReq); err != nil {
			return TransactionalBatchResult{}, badRequestErr("Invalid patch resourceBody")
		}
		patched, perr := ApplyPatch(StripSystemFields(decoded), patchReq)
		if perr != nil {
			return TransactionalBatchResult{}, perr
		}
		patched["id"] = docID
		doc, overflow, err := EncodeCosmosDocument(schema, pkKey, patched, h.schemaMode, h.overflowMode, h.strictLimit, now)
		if err != nil {
			return TransactionalBatchResult{}, err
		}
		if err := SaveCosmosDocWithOverflow(ctx, tx, doc, overflow, precond); err != nil {
			if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
				return TransactionalBatchResult{}, preconditionFailedErr("Precondition failed")
			}
			return TransactionalBatchResult{}, err
		}
		return TransactionalBatchResult{
			StatusCode:    http.StatusOK,
			ETag:          FormatCosmosETag(now),
			RequestCharge: 5.0,
		}, nil

	case "delete":
		existing, gerr := tx.Get(ctx, schema.ID, storeID)
		if gerr != nil {
			if errors.Is(gerr, nosqlstore.ErrNotFound) {
				return TransactionalBatchResult{}, docNotFoundErr(docID)
			}
			return TransactionalBatchResult{}, gerr
		}
		precond, cerr := CheckIfMatch(op.IfMatch, existing)
		if cerr != nil {
			return TransactionalBatchResult{}, cerr
		}
		if err := tx.Delete(ctx, schema.ID, storeID, precond); err != nil {
			if errors.Is(err, nosqlstore.ErrPreconditionFailed) {
				return TransactionalBatchResult{}, preconditionFailedErr("Precondition failed")
			}
			return TransactionalBatchResult{}, err
		}
		return TransactionalBatchResult{
			StatusCode:    http.StatusNoContent,
			RequestCharge: 5.0,
		}, nil

	default:
		return TransactionalBatchResult{}, badRequestErr(fmt.Sprintf("Unsupported batch operationType %q", op.OperationType))
	}
}

func isTransientBatchTxErr(err error) bool {
	if err == nil {
		return false
	}
	switch status.Code(err) {
	case codes.Aborted, codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	}
	de := errmap.FromError(err)
	if de == nil {
		return false
	}
	switch de.Kind {
	case errmap.KindAborted, errmap.KindUnavailable, errmap.KindThrottled, errmap.KindDeadlineExceeded:
		return true
	default:
		return false
	}
}

func statusFromError(err error) int {
	de := errmap.FromError(err)
	if de == nil {
		return http.StatusInternalServerError
	}
	if de.HTTPStatus != 0 {
		return de.HTTPStatus
	}
	switch de.Kind {
	case errmap.KindNotFound, errmap.KindContainerNotFound:
		return http.StatusNotFound
	case errmap.KindAlreadyExists, errmap.KindTransactionConflict:
		return http.StatusConflict
	case errmap.KindConditionalCheckFailed:
		return http.StatusPreconditionFailed
	case errmap.KindPayloadTooLarge:
		return http.StatusRequestEntityTooLarge
	case errmap.KindInvalidArgument:
		return http.StatusBadRequest
	case errmap.KindThrottled:
		return http.StatusTooManyRequests
	case errmap.KindAborted:
		return 449
	case errmap.KindUnavailable:
		return http.StatusServiceUnavailable
	case errmap.KindDeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}
