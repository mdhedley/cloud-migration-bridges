package ddbcore

import (
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const IndexDocDelim = "!~!"

// KeyAttr describes a DynamoDB partition or sort key attribute.
type KeyAttr struct {
	Name string `json:"name"`
	Type string `json:"type"` // "S", "N", or "B"
}

// IndexSchema describes a DynamoDB GSI or LSI.
type IndexSchema struct {
	Name             string   `json:"name"`
	IsGSI            bool     `json:"isGsi"`
	PK               KeyAttr  `json:"pk"`
	SK               *KeyAttr `json:"sk,omitempty"`
	ProjectionType   string   `json:"projectionType,omitempty"` // ALL, KEYS_ONLY, INCLUDE
	NonKeyAttributes []string `json:"nonKeyAttributes,omitempty"`
}

// TableSchema holds the schema and metadata for a provisioned DynamoDB table.
type TableSchema struct {
	Name          string                 `json:"name"`
	PK            KeyAttr                `json:"pk"`
	SK            *KeyAttr               `json:"sk,omitempty"`
	GSIs          map[string]IndexSchema `json:"gsis,omitempty"`
	LSIs          map[string]IndexSchema `json:"lsis,omitempty"`
	StreamEnabled bool                   `json:"streamEnabled"`
	StreamARN     string                 `json:"streamArn,omitempty"`
	TTLAttribute  string                 `json:"ttlAttribute,omitempty"`
	TTLEnabled    bool                   `json:"ttlEnabled"`
	Tags          map[string]string      `json:"tags,omitempty"`
	CreatedAt     time.Time              `json:"createdAt"`
}

// KeyItem extracts only the table primary key attributes from item.
func (s TableSchema) KeyItem(item Item) Item {
	out := make(Item, 2)
	if v, ok := item[s.PK.Name]; ok {
		out[s.PK.Name] = CloneAV(v)
	}
	if s.SK != nil {
		if v, ok := item[s.SK.Name]; ok {
			out[s.SK.Name] = CloneAV(v)
		}
	}
	return out
}

// DescribeMap returns the DynamoDB TableDescription wire object for s.
func (s TableSchema) DescribeMap() map[string]any {
	keySchema := []map[string]any{
		{"AttributeName": s.PK.Name, "KeyType": "HASH"},
	}
	attrDefs := []map[string]any{
		{"AttributeName": s.PK.Name, "AttributeType": s.PK.Type},
	}
	seenAttr := map[string]bool{s.PK.Name: true}
	if s.SK != nil {
		keySchema = append(keySchema, map[string]any{"AttributeName": s.SK.Name, "KeyType": "RANGE"})
		attrDefs = append(attrDefs, map[string]any{"AttributeName": s.SK.Name, "AttributeType": s.SK.Type})
		seenAttr[s.SK.Name] = true
	}

	var gsis []map[string]any
	for _, g := range s.GSIs {
		ks := []map[string]any{
			{"AttributeName": g.PK.Name, "KeyType": "HASH"},
		}
		if !seenAttr[g.PK.Name] {
			seenAttr[g.PK.Name] = true
			attrDefs = append(attrDefs, map[string]any{"AttributeName": g.PK.Name, "AttributeType": g.PK.Type})
		}
		if g.SK != nil {
			ks = append(ks, map[string]any{"AttributeName": g.SK.Name, "KeyType": "RANGE"})
			if !seenAttr[g.SK.Name] {
				seenAttr[g.SK.Name] = true
				attrDefs = append(attrDefs, map[string]any{"AttributeName": g.SK.Name, "AttributeType": g.SK.Type})
			}
		}
		projType := g.ProjectionType
		if projType == "" {
			projType = "ALL"
		}
		proj := map[string]any{"ProjectionType": projType}
		if len(g.NonKeyAttributes) > 0 {
			proj["NonKeyAttributes"] = g.NonKeyAttributes
		}
		gsis = append(gsis, map[string]any{
			"IndexName":   g.Name,
			"KeySchema":   ks,
			"Projection":  proj,
			"IndexStatus": "ACTIVE",
		})
	}

	desc := map[string]any{
		"TableName":            s.Name,
		"TableStatus":          "ACTIVE",
		"CreationDateTime":     float64(s.CreatedAt.Unix()),
		"KeySchema":            keySchema,
		"AttributeDefinitions": attrDefs,
		"TableArn":             "arn:aws:dynamodb:us-east-1:000000000000:table/" + s.Name,
		"BillingModeSummary": map[string]any{
			"BillingMode": "PAY_PER_REQUEST",
		},
		"ItemCount":      0,
		"TableSizeBytes": 0,
	}
	if len(gsis) > 0 {
		desc["GlobalSecondaryIndexes"] = gsis
	}
	if s.StreamEnabled {
		desc["StreamSpecification"] = map[string]any{
			"StreamEnabled":  true,
			"StreamViewType": "NEW_AND_OLD_IMAGES",
		}
		desc["LatestStreamArn"] = s.StreamARN
		desc["LatestStreamLabel"] = "2026-01-01T00:00:00.000"
	}
	return desc
}

// IndexCollectionName returns the backing nosqlstore collection name for a
// DynamoDB GSI/LSI shadow index: "__idx__<table>__<index>".
func IndexCollectionName(tableName, indexName string) string {
	return "__idx__" + tableName + "__" + indexName
}

// AVMatchesKeyType reports whether av matches keyType ("S", "N", or "B").
func AVMatchesKeyType(av AttributeValue, keyType string) bool {
	switch keyType {
	case "S":
		return av.S != nil
	case "N":
		return av.N != nil
	case "B":
		return av.HasB()
	default:
		return false
	}
}

// IndexDocID computes the deterministic, sort-preserving shadow index document ID
// for item under idx. Following DynamoDB sparse index semantics, if idx.PK or
// idx.SK (when defined) is missing or has a mismatched AttributeValue type,
// IndexDocID returns ("", false, nil) so the item is omitted from the index.
func IndexDocID(ts TableSchema, idx IndexSchema, item Item, baseDocID string) (string, bool, error) {
	if item == nil {
		return "", false, nil
	}
	pkAV, ok := item[idx.PK.Name]
	if !ok || !AVMatchesKeyType(pkAV, idx.PK.Type) {
		return "", false, nil
	}
	encIdxPK, err := EncodeKeyPart(idx.PK.Type, pkAV, false)
	if err != nil {
		return "", false, err
	}

	if baseDocID == "" {
		baseDocID, err = DocIDForKey(ts, item)
		if err != nil {
			return "", false, err
		}
	}

	if idx.SK != nil {
		skAV, ok := item[idx.SK.Name]
		if !ok || !AVMatchesKeyType(skAV, idx.SK.Type) {
			return "", false, nil
		}
		encIdxSK, err := EncodeKeyPart(idx.SK.Type, skAV, true)
		if err != nil {
			return "", false, err
		}
		return encIdxPK + IndexDocDelim + encIdxSK + IndexDocDelim + baseDocID, true, nil
	}

	return encIdxPK + IndexDocDelim + baseDocID, true, nil
}

// PrefixForIndexPK returns the shadow index DocID prefix "<enc_idx_pk>!~!" for
// scanning a single index partition key.
func PrefixForIndexPK(idx IndexSchema, pkVal AttributeValue) (string, error) {
	encPK, err := EncodeKeyPart(idx.PK.Type, pkVal, false)
	if err != nil {
		return "", err
	}
	return encPK + IndexDocDelim, nil
}

// ProjectIndexItem projects item according to idx.ProjectionType
// ("KEYS_ONLY", "INCLUDE", or "ALL").
func ProjectIndexItem(ts TableSchema, idx IndexSchema, item Item) Item {
	if item == nil {
		return nil
	}
	projType := strings.ToUpper(strings.TrimSpace(idx.ProjectionType))
	if projType == "" || projType == "ALL" {
		return CloneItem(item)
	}

	out := make(Item, 4+len(idx.NonKeyAttributes))
	copyKey := func(name string) {
		if name == "" {
			return
		}
		if v, ok := item[name]; ok {
			out[name] = CloneAV(v)
		}
	}

	copyKey(ts.PK.Name)
	if ts.SK != nil {
		copyKey(ts.SK.Name)
	}
	copyKey(idx.PK.Name)
	if idx.SK != nil {
		copyKey(idx.SK.Name)
	}

	if projType == "INCLUDE" {
		for _, attr := range idx.NonKeyAttributes {
			copyKey(attr)
		}
	}
	return out
}

// LookupTableIndex returns the named GSI or LSI from ts if present.
func LookupTableIndex(ts TableSchema, indexName string) (IndexSchema, bool) {
	if indexName == "" {
		return IndexSchema{}, false
	}
	if gsi, ok := ts.GSIs[indexName]; ok {
		return gsi, true
	}
	if lsi, ok := ts.LSIs[indexName]; ok {
		return lsi, true
	}
	return IndexSchema{}, false
}

// AllTableIndexes returns all GSIs and LSIs sorted by Name.
func AllTableIndexes(ts TableSchema) []IndexSchema {
	total := len(ts.GSIs) + len(ts.LSIs)
	if total == 0 {
		return nil
	}
	out := make([]IndexSchema, 0, total)
	for _, gsi := range ts.GSIs {
		out = append(out, gsi)
	}
	for _, lsi := range ts.LSIs {
		out = append(out, lsi)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// BuildKeyRangeForKeyCondition builds a backend-agnostic coretypes.KeyRange from
// a parsed KeyConditionExpression.
func BuildKeyRangeForKeyCondition(
	ts TableSchema,
	indexName string,
	idx IndexSchema,
	hasIndex bool,
	kc *ParsedKeyCondition,
	scanForward bool,
	exclusiveStartKey Item,
	limit int,
) (kr coretypes.KeyRange, isExact bool, skFallback bool, err error) {
	coll := ts.Name
	pkAttr := ts.PK
	skAttr := ts.SK
	if hasIndex {
		coll = IndexCollectionName(ts.Name, indexName)
		pkAttr = idx.PK
		skAttr = idx.SK
	}

	var pkPrefix string
	if hasIndex {
		pkPrefix, err = PrefixForIndexPK(idx, kc.PKValue)
	} else {
		pkPrefix, err = PrefixForPK(ts, kc.PKValue)
	}
	if err != nil {
		return coretypes.KeyRange{}, false, false, err
	}

	kr = coretypes.KeyRange{
		Collection: coll,
		PrefixID:   pkPrefix,
		Descending: !scanForward,
		Limit:      limit,
	}
	isExact = true

	if kc.HasSK && skAttr != nil {
		enc1, eerr := EncodeKeyPart(skAttr.Type, kc.SKVal1, true)
		if eerr != nil {
			return coretypes.KeyRange{}, false, false, eerr
		}
		var enc2 string
		if kc.SKOp == "BETWEEN" {
			enc2, eerr = EncodeKeyPart(skAttr.Type, kc.SKVal2, true)
			if eerr != nil {
				return coretypes.KeyRange{}, false, false, eerr
			}
		}

		// EncodeOrderedStringKey hex-encodes unsafe strings with "~x~" which sorts after plain ASCII.
		if skAttr.Type == "S" && kc.SKOp != "=" &&
			(strings.HasPrefix(enc1, "~x~") || (kc.SKOp == "BETWEEN" && strings.HasPrefix(enc2, "~x~"))) {
			kr.Limit = 0
			kr.Descending = false
			return kr, false, true, nil
		}

		if !hasIndex {
			switch kc.SKOp {
			case "=":
				kr.StartAt = pkPrefix + enc1
				kr.EndAt = pkPrefix + enc1
			case "<":
				kr.EndBefore = pkPrefix + enc1
			case "<=":
				kr.EndAt = pkPrefix + enc1
			case ">":
				kr.AfterID = pkPrefix + enc1
				if skAttr.Type == "S" {
					kr.EndBefore = pkPrefix + "~"
				}
			case ">=":
				kr.StartAt = pkPrefix + enc1
				if skAttr.Type == "S" {
					kr.EndBefore = pkPrefix + "~"
					isExact = false
				}
			case "BETWEEN":
				kr.StartAt = pkPrefix + enc1
				kr.EndAt = pkPrefix + enc2
			case "begins_with":
				kr.PrefixID = pkPrefix + enc1
			}
		} else {
			switch kc.SKOp {
			case "=":
				kr.PrefixID = pkPrefix + enc1 + IndexDocDelim
			case "<":
				kr.EndBefore = pkPrefix + enc1
				if skAttr.Type == "S" {
					isExact = false
				}
			case "<=":
				kr.EndAt = pkPrefix + enc1 + IndexDocDelim + "\uf8ff"
				if skAttr.Type == "S" {
					isExact = false
				}
			case ">":
				kr.AfterID = pkPrefix + enc1 + IndexDocDelim + "\uf8ff"
				if skAttr.Type == "S" {
					kr.EndBefore = pkPrefix + "~"
					isExact = false
				}
			case ">=":
				kr.StartAt = pkPrefix + enc1
				if skAttr.Type == "S" {
					kr.EndBefore = pkPrefix + "~"
					isExact = false
				}
			case "BETWEEN":
				kr.StartAt = pkPrefix + enc1
				kr.EndAt = pkPrefix + enc2 + IndexDocDelim + "\uf8ff"
				if skAttr.Type == "S" {
					isExact = false
				}
			case "begins_with":
				kr.PrefixID = pkPrefix + enc1
				isExact = false
			}
		}
	} else if skAttr != nil && skAttr.Type == "S" {
		kr.EndBefore = pkPrefix + "~"
	}
	_ = pkAttr

	if len(exclusiveStartKey) > 0 {
		baseDocID, derr := DocIDForKey(ts, exclusiveStartKey)
		if derr != nil {
			return coretypes.KeyRange{}, false, false, derr
		}
		var cursorID string
		if !hasIndex {
			cursorID = baseDocID
		} else {
			idxDocID, ok, ierr := IndexDocID(ts, idx, exclusiveStartKey, baseDocID)
			if ierr != nil {
				return coretypes.KeyRange{}, false, false, ierr
			}
			if !ok {
				return coretypes.KeyRange{}, false, false, validationErr("Invalid ExclusiveStartKey for index " + indexName)
			}
			cursorID = idxDocID
		}
		isXCursor := false
		if skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
			if eskSK, ok := exclusiveStartKey[skAttr.Name]; ok && eskSK.S != nil {
				if encCursorSK, eerr := EncodeKeyPart("S", eskSK, true); eerr == nil && strings.HasPrefix(encCursorSK, "~x~") {
					isXCursor = true
				}
			}
		}
		if isXCursor {
			isExact = false
		} else {
			kr.StartAfter = cursorID
		}
	}
	return kr, isExact, false, nil
}
