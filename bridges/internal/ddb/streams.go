package ddb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const streamShardCount = 4

type shardCursor struct {
	Table string `json:"t"`
	Shard int    `json:"s"`
	LSN   int64  `json:"l"`
}

func encodeShardIterator(c shardCursor) string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeShardIterator(tok string) (shardCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(tok))
	if err != nil {
		return shardCursor{}, validationErr("Invalid ShardIterator")
	}
	var c shardCursor
	if err := json.Unmarshal(raw, &c); err != nil || c.Table == "" || c.Shard < 0 || c.Shard >= streamShardCount {
		return shardCursor{}, validationErr("Invalid ShardIterator payload")
	}
	return c, nil
}

func (h *Handler) handleStreams(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	switch cls.Operation {
	case "ListStreams":
		var req struct {
			TableName string `json:"TableName"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		var streams []map[string]any
		for _, ts := range h.catalog.ListAll() {
			if !ts.StreamEnabled {
				continue
			}
			if req.TableName != "" && ts.Name != req.TableName {
				continue
			}
			streams = append(streams, map[string]any{
				"StreamArn":   ts.StreamARN,
				"TableName":   ts.Name,
				"StreamLabel": "2026-01-01T00:00:00.000",
			})
		}
		if streams == nil {
			streams = []map[string]any{}
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{
			"Streams": streams,
		})

	case "DescribeStream":
		var req struct {
			StreamArn string `json:"StreamArn"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		ts, ok := h.findTableByStreamARN(req.StreamArn)
		if !ok {
			return &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				Code:       "ResourceNotFoundException",
				HTTPStatus: http.StatusBadRequest,
				Message:    "Stream not found: " + req.StreamArn,
			}
		}
		shards := make([]map[string]any, streamShardCount)
		for i := 0; i < streamShardCount; i++ {
			shards[i] = map[string]any{
				"ShardId": fmt.Sprintf("shardId-%08d", i),
				"SequenceNumberRange": map[string]any{
					"StartingSequenceNumber": "000000000000000000000",
				},
			}
		}
		desc := ts.DescribeMap()
		return writeResponse(w, cls, http.StatusOK, map[string]any{
			"StreamDescription": map[string]any{
				"StreamArn":               ts.StreamARN,
				"StreamLabel":             "2026-01-01T00:00:00.000",
				"StreamStatus":            "ENABLED",
				"StreamViewType":          "NEW_AND_OLD_IMAGES",
				"CreationRequestDateTime": float64(ts.CreatedAt.Unix()),
				"TableName":               ts.Name,
				"KeySchema":               desc["KeySchema"],
				"Shards":                  shards,
			},
		})

	case "GetShardIterator":
		var req struct {
			StreamArn         string `json:"StreamArn"`
			ShardId           string `json:"ShardId"`
			ShardIteratorType string `json:"ShardIteratorType"`
			SequenceNumber    string `json:"SequenceNumber"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		ts, ok := h.findTableByStreamARN(req.StreamArn)
		if !ok {
			return &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				Code:       "ResourceNotFoundException",
				HTTPStatus: http.StatusBadRequest,
				Message:    "Stream not found: " + req.StreamArn,
			}
		}
		shardIdx, err := parseShardID(req.ShardId)
		if err != nil {
			return err
		}
		var afterLSN int64
		switch strings.ToUpper(req.ShardIteratorType) {
		case "TRIM_HORIZON", "":
			afterLSN = 0
		case "LATEST":
			_, lastLSN, err := h.store.ReadChanges(ctx, ts.Name, shardIdx, 0, 0)
			if err != nil {
				return err
			}
			afterLSN = lastLSN
		case "AT_SEQUENCE_NUMBER":
			n, _ := strconv.ParseInt(strings.TrimSpace(req.SequenceNumber), 10, 64)
			if n > 0 {
				afterLSN = n - 1
			}
		case "AFTER_SEQUENCE_NUMBER":
			n, _ := strconv.ParseInt(strings.TrimSpace(req.SequenceNumber), 10, 64)
			afterLSN = n
		default:
			return validationErr("Unsupported ShardIteratorType: " + req.ShardIteratorType)
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{
			"ShardIterator": encodeShardIterator(shardCursor{
				Table: ts.Name,
				Shard: shardIdx,
				LSN:   afterLSN,
			}),
		})

	case "GetRecords":
		var req struct {
			ShardIterator string `json:"ShardIterator"`
			Limit         int    `json:"Limit"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		cur, err := decodeShardIterator(req.ShardIterator)
		if err != nil {
			return err
		}
		ts, ok := h.catalog.Get(cur.Table)
		if !ok {
			return &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				Code:       "ResourceNotFoundException",
				HTTPStatus: http.StatusBadRequest,
				Message:    "Table not found for stream",
			}
		}
		limit := req.Limit
		if limit <= 0 || limit > 1000 {
			limit = 1000
		}
		evs, lastLSN, err := h.timedReadChanges(ctx, "GetRecords", cur.Table, cur.Shard, cur.LSN, limit)
		if err != nil {
			return err
		}

		records := make([]map[string]any, 0, len(evs))
		for _, ev := range evs {
			rec := h.changeEventToStreamRecord(ts, ev, h.schemaMode)
			records = append(records, rec)
		}
		nextCur := shardCursor{
			Table: cur.Table,
			Shard: cur.Shard,
			LSN:   lastLSN,
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{
			"Records":           records,
			"NextShardIterator": encodeShardIterator(nextCur),
		})

	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "UnknownOperationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Unknown DynamoDBStreams operation: " + cls.Operation,
		}
	}
}

func (h *Handler) findTableByStreamARN(arn string) (TableSchema, bool) {
	for _, ts := range h.catalog.ListAll() {
		if ts.StreamEnabled && ts.StreamARN == arn {
			return ts, true
		}
	}
	return TableSchema{}, false
}

func parseShardID(id string) (int, error) {
	if !strings.HasPrefix(id, "shardId-") {
		return 0, validationErr("Invalid ShardId: " + id)
	}
	n, err := strconv.Atoi(strings.TrimPrefix(id, "shardId-"))
	if err != nil || n < 0 || n >= streamShardCount {
		return 0, validationErr("Invalid ShardId: " + id)
	}
	return n, nil
}

func (h *Handler) changeEventToStreamRecord(ts TableSchema, ev nosqlstore.ChangeEvent, mode codec.SchemaMode) map[string]any {
	var oldItem, newItem Item
	if ev.OldFields != nil {
		oldItem, _ = DocumentFieldsToItem(ev.OldFields, mode)
	}
	if ev.NewFields != nil {
		newItem, _ = DocumentFieldsToItem(ev.NewFields, mode)
	}
	srcForKeys := newItem
	if srcForKeys == nil {
		srcForKeys = oldItem
	}
	keys := ts.KeyItem(srcForKeys)

	ddbBody := map[string]any{
		"ApproximateCreationDateTime": float64(ev.Timestamp.Unix()),
		"Keys":                        keys,
		"SequenceNumber":              fmt.Sprintf("%021d", ev.LSN),
		"SizeBytes":                   CalculateItemSizeBytes(srcForKeys),
		"StreamViewType":              "NEW_AND_OLD_IMAGES",
	}
	if newItem != nil {
		ddbBody["NewImage"] = newItem
	}
	if oldItem != nil {
		ddbBody["OldImage"] = oldItem
	}
	return map[string]any{
		"eventID":      uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("%s:%d", ev.Collection, ev.LSN))).String(),
		"eventName":    ev.EventName,
		"eventVersion": "1.1",
		"eventSource":  "aws:dynamodb",
		"awsRegion":    "us-east-1",
		"dynamodb":     ddbBody,
	}
}
