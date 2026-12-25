package cosmos

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
)

func (h *Handler) handleChangeFeed(ctx context.Context, w http.ResponseWriter, r *http.Request, db string, schema ContainerSchema) error {
	aim := strings.ToLower(strings.TrimSpace(r.Header.Get("A-IM")))
	fullFidelity := strings.Contains(aim, "fullfidelity")

	var afterLSN int64
	if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm != "" {
		clean := strings.Trim(strings.TrimPrefix(inm, "W/"), `"`)
		if clean != "" && clean != "*" {
			parsed, err := strconv.ParseInt(clean, 10, 64)
			if err != nil {
				return badRequestErr("Invalid If-None-Match Change Feed ETag")
			}
			afterLSN = parsed
		}
	}

	shardID := -1
	if schema.ChangeFeedVirtualRanges > 1 {
		if rng := strings.TrimSpace(r.Header.Get("x-ms-documentdb-partitionkeyrangeid")); rng != "" {
			if n, err := strconv.Atoi(rng); err == nil && n >= 0 {
				shardID = n % schema.ChangeFeedVirtualRanges
			}
		}
	}

	maxItems := ParseMaxItemCount(r.Header.Get("x-ms-max-item-count"))

	start := time.Now()
	events, lastLSN, err := h.store.ReadChanges(ctx, schema.ID, shardID, afterLSN, 0)
	h.observeBackend(ctx, "ReadChangeFeed", start)
	if err != nil {
		return err
	}

	// Deduplicate to latest snapshot per document, preserving final commit order.
	type feedEntry struct {
		lsn     int64
		deleted bool
		doc     map[string]any
		oldDoc  map[string]any
	}
	byID := make(map[string]*feedEntry, len(events))
	order := make([]string, 0, len(events))
	for _, ev := range events {
		if ev.LSN > lastLSN {
			lastLSN = ev.LSN
		}
		if _, seen := byID[ev.DocID]; !seen {
			order = append(order, ev.DocID)
		}
		if ev.EventName == "REMOVE" {
			byID[ev.DocID] = &feedEntry{
				lsn:     ev.LSN,
				deleted: true,
				oldDoc:  ev.OldFields,
			}
			continue
		}
		synth := &nosqlstore.Document{
			Collection: schema.ID,
			ID:         ev.DocID,
			Fields:     ev.NewFields,
			UpdateTime: ev.Timestamp,
			LSN:        ev.LSN,
		}
		decoded, decErr := DecodeCosmosDocument(ctx, h.store, nil, db, schema, synth)
		if decErr != nil {
			continue
		}
		byID[ev.DocID] = &feedEntry{
			lsn: ev.LSN,
			doc: decoded,
		}
	}

	docs := make([]map[string]any, 0, len(order))
	for _, id := range order {
		entry := byID[id]
		if entry == nil {
			continue
		}
		if entry.deleted {
			if !fullFidelity {
				continue
			}
			docs = append(docs, map[string]any{
				"current": map[string]any{},
				"metadata": map[string]any{
					"operationType": "delete",
					"lsn":           entry.lsn,
				},
				"previous": entry.oldDoc,
			})
			continue
		}
		docs = append(docs, entry.doc)
		if maxItems > 0 && len(docs) >= maxItems {
			break
		}
	}

	etag := fmt.Sprintf(`"%d"`, lastLSN)
	h.recordLSN(lastLSN)
	setCosmosHeaders(w.Header(), r, "1.00", FormatCosmosSessionToken(lastLSN))
	w.Header().Set("X-Ms-Alt-Content-Path", cosmosCollAltContentPath(db, schema.ID))
	w.Header().Set("ETag", etag)
	w.Header().Set("x-ms-item-count", strconv.Itoa(len(docs)))

	if len(docs) == 0 {
		w.WriteHeader(http.StatusNotModified)
		return nil
	}

	return writeJSONWithStatus(w, r, http.StatusOK, map[string]any{
		"_rid":      schema.RID,
		"Documents": docs,
		"_count":    len(docs),
	})
}
