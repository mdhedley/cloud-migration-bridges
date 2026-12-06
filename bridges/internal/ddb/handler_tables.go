package ddb

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// --- Control Plane ---

func (h *Handler) handleListTables(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		ExclusiveStartTableName string `json:"ExclusiveStartTableName"`
		Limit                   int    `json:"Limit"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	// Consult store (triggers FaultInjectingStore if fault injected on ListTables as in E2E-T2-F05-02).
	if _, err := h.timedListCollections(ctx, "ListTables"); err != nil {
		return err
	}
	names := h.catalog.List()
	if req.ExclusiveStartTableName != "" {
		idx := 0
		for idx < len(names) && names[idx] <= req.ExclusiveStartTableName {
			idx++
		}
		names = names[idx:]
	}
	var last string
	if req.Limit > 0 && len(names) > req.Limit {
		names = names[:req.Limit]
		last = names[len(names)-1]
	}
	resp := map[string]any{"TableNames": names}
	if last != "" {
		resp["LastEvaluatedTableName"] = last
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func (h *Handler) handleDescribeTable(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"Table": ts.DescribeMap(),
	})
}

func (h *Handler) handleCreateTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
		KeySchema []struct {
			AttributeName string `json:"AttributeName"`
			KeyType       string `json:"KeyType"`
		} `json:"KeySchema"`
		AttributeDefinitions []struct {
			AttributeName string `json:"AttributeName"`
			AttributeType string `json:"AttributeType"`
		} `json:"AttributeDefinitions"`
		GlobalSecondaryIndexes []struct {
			IndexName string `json:"IndexName"`
			KeySchema []struct {
				AttributeName string `json:"AttributeName"`
				KeyType       string `json:"KeyType"`
			} `json:"KeySchema"`
			Projection struct {
				ProjectionType   string   `json:"ProjectionType"`
				NonKeyAttributes []string `json:"NonKeyAttributes"`
			} `json:"Projection"`
		} `json:"GlobalSecondaryIndexes"`
		LocalSecondaryIndexes []struct {
			IndexName string `json:"IndexName"`
			KeySchema []struct {
				AttributeName string `json:"AttributeName"`
				KeyType       string `json:"KeyType"`
			} `json:"KeySchema"`
			Projection struct {
				ProjectionType   string   `json:"ProjectionType"`
				NonKeyAttributes []string `json:"NonKeyAttributes"`
			} `json:"Projection"`
		} `json:"LocalSecondaryIndexes"`
		StreamSpecification *struct {
			StreamEnabled bool `json:"StreamEnabled"`
		} `json:"StreamSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if req.TableName == "" {
		return validationErr("TableName is required")
	}

	if existing, found := h.catalog.Get(req.TableName); found {
		if cpRes, ok := cpguard.ResultFromContext(ctx); ok && cpRes.Decision == cpguard.DecisionAllowIdempotent {
			return writeResponse(w, cls, http.StatusOK, map[string]any{
				"TableDescription": existing.DescribeMap(),
			})
		}
		return &errmap.DomainError{
			Kind:       errmap.KindAlreadyExists,
			Code:       "ResourceInUseException",
			HTTPStatus: http.StatusBadRequest,
			Message:    fmt.Sprintf("Table already exists: %s", req.TableName),
		}
	}

	attrTypes := make(map[string]string, len(req.AttributeDefinitions))
	for _, ad := range req.AttributeDefinitions {
		attrTypes[ad.AttributeName] = ad.AttributeType
	}
	var pk KeyAttr
	var sk *KeyAttr
	for _, ks := range req.KeySchema {
		t := attrTypes[ks.AttributeName]
		if t == "" {
			t = "S"
		}
		if ks.KeyType == "HASH" {
			pk = KeyAttr{Name: ks.AttributeName, Type: t}
		} else if ks.KeyType == "RANGE" {
			sk = &KeyAttr{Name: ks.AttributeName, Type: t}
		}
	}
	if pk.Name == "" {
		pk = KeyAttr{Name: "PK", Type: "S"}
	}
	gsis := make(map[string]IndexSchema)
	for _, g := range req.GlobalSecondaryIndexes {
		var gpk KeyAttr
		var gsk *KeyAttr
		for _, ks := range g.KeySchema {
			t := attrTypes[ks.AttributeName]
			if t == "" {
				t = "S"
			}
			if ks.KeyType == "HASH" {
				gpk = KeyAttr{Name: ks.AttributeName, Type: t}
			} else if ks.KeyType == "RANGE" {
				gsk = &KeyAttr{Name: ks.AttributeName, Type: t}
			}
		}
		gsis[g.IndexName] = IndexSchema{
			Name:             g.IndexName,
			IsGSI:            true,
			PK:               gpk,
			SK:               gsk,
			ProjectionType:   g.Projection.ProjectionType,
			NonKeyAttributes: g.Projection.NonKeyAttributes,
		}
	}
	lsis := make(map[string]IndexSchema)
	for _, l := range req.LocalSecondaryIndexes {
		var lpk KeyAttr
		var lsk *KeyAttr
		for _, ks := range l.KeySchema {
			t := attrTypes[ks.AttributeName]
			if t == "" {
				t = "S"
			}
			if ks.KeyType == "HASH" {
				lpk = KeyAttr{Name: ks.AttributeName, Type: t}
			} else if ks.KeyType == "RANGE" {
				lsk = &KeyAttr{Name: ks.AttributeName, Type: t}
			}
		}
		lsis[l.IndexName] = IndexSchema{
			Name:             l.IndexName,
			IsGSI:            false,
			PK:               lpk,
			SK:               lsk,
			ProjectionType:   l.Projection.ProjectionType,
			NonKeyAttributes: l.Projection.NonKeyAttributes,
		}
	}
	ts := TableSchema{
		Name:          req.TableName,
		PK:            pk,
		SK:            sk,
		GSIs:          gsis,
		LSIs:          lsis,
		StreamEnabled: req.StreamSpecification != nil && req.StreamSpecification.StreamEnabled,
		CreatedAt:     time.Now().UTC(),
	}
	if err := h.store.EnsureCollection(ctx, ts.Name); err != nil {
		return err
	}
	for _, idx := range allTableIndexes(ts) {
		if err := h.store.EnsureCollection(ctx, IndexCollectionName(ts.Name, idx.Name)); err != nil {
			return err
		}
	}
	h.catalog.Put(ts)
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": ts.DescribeMap(),
	})
}

func (h *Handler) handleUpdateTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName            string `json:"TableName"`
		AttributeDefinitions []struct {
			AttributeName string `json:"AttributeName"`
			AttributeType string `json:"AttributeType"`
		} `json:"AttributeDefinitions"`
		GlobalSecondaryIndexUpdates []struct {
			Create *struct {
				IndexName string `json:"IndexName"`
				KeySchema []struct {
					AttributeName string `json:"AttributeName"`
					KeyType       string `json:"KeyType"`
				} `json:"KeySchema"`
				Projection struct {
					ProjectionType   string   `json:"ProjectionType"`
					NonKeyAttributes []string `json:"NonKeyAttributes"`
				} `json:"Projection"`
			} `json:"Create"`
			Delete *struct {
				IndexName string `json:"IndexName"`
			} `json:"Delete"`
			Update *struct {
				IndexName string `json:"IndexName"`
			} `json:"Update"`
		} `json:"GlobalSecondaryIndexUpdates"`
		StreamSpecification *struct {
			StreamEnabled bool `json:"StreamEnabled"`
		} `json:"StreamSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}

	changed := false
	if req.StreamSpecification != nil {
		ts.StreamEnabled = req.StreamSpecification.StreamEnabled
		if ts.StreamEnabled && ts.StreamARN == "" {
			ts.StreamARN = streamARNForTable(ts.Name)
		}
		changed = true
	}

	if len(req.GlobalSecondaryIndexUpdates) > 0 {
		attrTypes := make(map[string]string, len(req.AttributeDefinitions)+4)
		attrTypes[ts.PK.Name] = ts.PK.Type
		if ts.SK != nil {
			attrTypes[ts.SK.Name] = ts.SK.Type
		}
		for _, g := range ts.GSIs {
			attrTypes[g.PK.Name] = g.PK.Type
			if g.SK != nil {
				attrTypes[g.SK.Name] = g.SK.Type
			}
		}
		for _, ad := range req.AttributeDefinitions {
			attrTypes[ad.AttributeName] = ad.AttributeType
		}

		newGSIs := make(map[string]IndexSchema, len(ts.GSIs)+len(req.GlobalSecondaryIndexUpdates))
		for k, v := range ts.GSIs {
			newGSIs[k] = v
		}
		ts.GSIs = newGSIs

		for _, upd := range req.GlobalSecondaryIndexUpdates {
			switch {
			case upd.Create != nil:
				c := upd.Create
				if c.IndexName == "" {
					return validationErr("GlobalSecondaryIndexUpdates.Create.IndexName is required")
				}
				if _, exists := ts.GSIs[c.IndexName]; exists {
					return validationErr("Global secondary index already exists: " + c.IndexName)
				}
				if _, exists := ts.LSIs[c.IndexName]; exists {
					return validationErr("Local secondary index already exists: " + c.IndexName)
				}
				var gpk KeyAttr
				var gsk *KeyAttr
				for _, ks := range c.KeySchema {
					t := attrTypes[ks.AttributeName]
					if t == "" {
						t = "S"
					}
					if ks.KeyType == "HASH" {
						gpk = KeyAttr{Name: ks.AttributeName, Type: t}
					} else if ks.KeyType == "RANGE" {
						gsk = &KeyAttr{Name: ks.AttributeName, Type: t}
					}
				}
				if gpk.Name == "" {
					return validationErr("GlobalSecondaryIndexUpdates.Create requires HASH KeySchema")
				}
				idx := IndexSchema{
					Name:             c.IndexName,
					IsGSI:            true,
					PK:               gpk,
					SK:               gsk,
					ProjectionType:   c.Projection.ProjectionType,
					NonKeyAttributes: c.Projection.NonKeyAttributes,
				}
				ts.GSIs[idx.Name] = idx
				if err := h.backfillIndex(ctx, ts, idx); err != nil {
					return err
				}
				changed = true

			case upd.Delete != nil:
				idxName := upd.Delete.IndexName
				if _, exists := ts.GSIs[idxName]; !exists {
					return &errmap.DomainError{
						Kind:       errmap.KindNotFound,
						Code:       "ResourceNotFoundException",
						HTTPStatus: http.StatusBadRequest,
						Message:    "Global secondary index not found: " + idxName,
					}
				}
				delete(ts.GSIs, idxName)
				if err := h.store.DeleteCollection(ctx, IndexCollectionName(ts.Name, idxName)); err != nil {
					return err
				}
				changed = true

			case upd.Update != nil:
				if _, exists := ts.GSIs[upd.Update.IndexName]; !exists {
					return &errmap.DomainError{
						Kind:       errmap.KindNotFound,
						Code:       "ResourceNotFoundException",
						HTTPStatus: http.StatusBadRequest,
						Message:    "Global secondary index not found: " + upd.Update.IndexName,
					}
				}
				changed = true
			}
		}
	}

	if changed {
		h.catalog.Put(ts)
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": ts.DescribeMap(),
	})
}

func (h *Handler) handleDeleteTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	for _, idx := range allTableIndexes(ts) {
		if err := h.store.DeleteCollection(ctx, IndexCollectionName(ts.Name, idx.Name)); err != nil {
			return err
		}
	}
	if err := h.store.DeleteCollection(ctx, ts.Name); err != nil {
		return err
	}
	h.catalog.Delete(ts.Name)
	desc := ts.DescribeMap()
	desc["TableStatus"] = "DELETING"
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": desc,
	})
}

func (h *Handler) handleDescribeTTL(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	ttlStatus := "DISABLED"
	if ts.TTLEnabled {
		ttlStatus = "ENABLED"
	}
	desc := map[string]any{"TimeToLiveStatus": ttlStatus}
	if ts.TTLAttribute != "" {
		desc["AttributeName"] = ts.TTLAttribute
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TimeToLiveDescription": desc,
	})
}

func (h *Handler) handleUpdateTTL(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName               string `json:"TableName"`
		TimeToLiveSpecification struct {
			AttributeName string `json:"AttributeName"`
			Enabled       bool   `json:"Enabled"`
		} `json:"TimeToLiveSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	ts.TTLAttribute = req.TimeToLiveSpecification.AttributeName
	ts.TTLEnabled = req.TimeToLiveSpecification.Enabled
	h.catalog.Put(ts)
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TimeToLiveSpecification": map[string]any{
			"AttributeName": ts.TTLAttribute,
			"Enabled":       ts.TTLEnabled,
		},
	})
}

func (h *Handler) handleDescribeLimits(_ context.Context, w http.ResponseWriter, _ *http.Request, cls protocol.Classification) error {
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"AccountMaxReadCapacityUnits":  80000,
		"AccountMaxWriteCapacityUnits": 80000,
		"TableMaxReadCapacityUnits":    40000,
		"TableMaxWriteCapacityUnits":   40000,
	})
}

func (h *Handler) handleDescribeEndpoints(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	addr := h.advertisedHost
	if addr == "" {
		addr = r.Host
	}
	if addr == "" {
		addr = "127.0.0.1:8081"
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"Endpoints": []map[string]any{
			{
				"Address":              addr,
				"CachePeriodInMinutes": 1440,
			},
		},
	})
}

func tableNameFromARN(arn string) string {
	if idx := strings.Index(arn, ":table/"); idx >= 0 {
		rest := arn[idx+len(":table/"):]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			rest = rest[:slash]
		}
		return rest
	}
	return ""
}

func (h *Handler) handleTags(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	switch cls.Operation {
	case "ListTagsOfResource":
		var req struct {
			ResourceArn string `json:"ResourceArn"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		ts, err := h.requireTable(tbl)
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(ts.Tags))
		for k := range ts.Tags {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		tags := make([]map[string]string, 0, len(keys))
		for _, k := range keys {
			tags = append(tags, map[string]string{"Key": k, "Value": ts.Tags[k]})
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{"Tags": tags})
	case "TagResource":
		var req struct {
			ResourceArn string `json:"ResourceArn"`
			Tags        []struct {
				Key   string `json:"Key"`
				Value string `json:"Value"`
			} `json:"Tags"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		if _, err := h.requireTable(tbl); err != nil {
			return err
		}
		tagMap := make(map[string]string, len(req.Tags))
		for _, t := range req.Tags {
			if t.Key == "" {
				return validationErr("Tag Key cannot be empty")
			}
			tagMap[t.Key] = t.Value
		}
		h.catalog.SetTags(tbl, tagMap)
		return writeResponse(w, cls, http.StatusOK, map[string]any{})
	case "UntagResource":
		var req struct {
			ResourceArn string   `json:"ResourceArn"`
			TagKeys     []string `json:"TagKeys"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		if _, err := h.requireTable(tbl); err != nil {
			return err
		}
		h.catalog.RemoveTags(tbl, req.TagKeys)
		return writeResponse(w, cls, http.StatusOK, map[string]any{})
	}
	return nil
}
