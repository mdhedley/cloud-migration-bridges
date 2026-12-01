package ddb

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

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

// Catalog manages provisioned DynamoDB table schemas (pre-seeded for E2E & local dev,
// plus optional BRIDGE_DDB_TABLES_JSON / DDB_TABLES_JSON overrides).
type Catalog struct {
	mu     sync.RWMutex
	tables map[string]TableSchema
}

// NewDefaultCatalog initializes the catalog with Orders (with GSI1 + Streams)
// and LedgerNumSK (numeric SK + Streams), plus optional E2E_DDB_TABLE and JSON env overrides.
func NewDefaultCatalog() *Catalog {
	now := time.Now().UTC()
	c := &Catalog{
		tables: map[string]TableSchema{
			"Orders": {
				Name: "Orders",
				PK:   KeyAttr{Name: "PK", Type: "S"},
				SK:   &KeyAttr{Name: "SK", Type: "S"},
				GSIs: map[string]IndexSchema{
					"GSI1": {
						Name:           "GSI1",
						IsGSI:          true,
						PK:             KeyAttr{Name: "GSI1PK", Type: "S"},
						SK:             &KeyAttr{Name: "GSI1SK", Type: "S"},
						ProjectionType: "ALL",
					},
				},
				StreamEnabled: true,
				StreamARN:     streamARNForTable("Orders"),
				CreatedAt:     now,
			},
			"LedgerNumSK": {
				Name:          "LedgerNumSK",
				PK:            KeyAttr{Name: "PK", Type: "S"},
				SK:            &KeyAttr{Name: "SK", Type: "N"},
				StreamEnabled: true,
				StreamARN:     streamARNForTable("LedgerNumSK"),
				CreatedAt:     now,
			},
		},
	}

	if e2eTbl := strings.TrimSpace(os.Getenv("E2E_DDB_TABLE")); e2eTbl != "" {
		if _, exists := c.tables[e2eTbl]; !exists {
			c.tables[e2eTbl] = TableSchema{
				Name: e2eTbl,
				PK:   KeyAttr{Name: "PK", Type: "S"},
				SK:   &KeyAttr{Name: "SK", Type: "S"},
				GSIs: map[string]IndexSchema{
					"GSI1": {
						Name:           "GSI1",
						IsGSI:          true,
						PK:             KeyAttr{Name: "GSI1PK", Type: "S"},
						SK:             &KeyAttr{Name: "GSI1SK", Type: "S"},
						ProjectionType: "ALL",
					},
				},
				StreamEnabled: true,
				StreamARN:     streamARNForTable(e2eTbl),
				CreatedAt:     now,
			}
		}
	}

	for _, envName := range []string{"BRIDGE_DDB_TABLES_JSON", "DDB_TABLES_JSON"} {
		if raw := strings.TrimSpace(os.Getenv(envName)); raw != "" {
			var list []TableSchema
			if json.Unmarshal([]byte(raw), &list) == nil {
				for _, t := range list {
					if t.Name == "" {
						continue
					}
					if t.CreatedAt.IsZero() {
						t.CreatedAt = now
					}
					if t.StreamEnabled && t.StreamARN == "" {
						t.StreamARN = streamARNForTable(t.Name)
					}
					c.tables[t.Name] = t
				}
			}
		}
	}
	return c
}

func streamARNForTable(table string) string {
	return "arn:aws:dynamodb:us-east-1:000000000000:table/" + table + "/stream/2026-01-01T00:00:00.000"
}

// Exists implements cpguard.ResourceExistenceChecker.
func (c *Catalog) Exists(_ context.Context, tableName string) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.tables[tableName]
	return ok, nil
}

func cloneSchema(s TableSchema) TableSchema {
	if s.Tags != nil {
		cp := make(map[string]string, len(s.Tags))
		for k, v := range s.Tags {
			cp[k] = v
		}
		s.Tags = cp
	}
	return s
}

// Get returns the TableSchema for tableName if registered.
func (c *Catalog) Get(tableName string) (TableSchema, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.tables[tableName]
	if !ok {
		return TableSchema{}, false
	}
	return cloneSchema(s), true
}

// Put registers or updates a TableSchema.
func (c *Catalog) Put(s TableSchema) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	if s.StreamEnabled && s.StreamARN == "" {
		s.StreamARN = streamARNForTable(s.Name)
	}
	c.tables[s.Name] = cloneSchema(s)
}

// SetTags merges tags onto tableName under the catalog write lock.
func (c *Catalog) SetTags(tableName string, tags map[string]string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.tables[tableName]
	if !ok {
		return false
	}
	if s.Tags == nil {
		s.Tags = make(map[string]string, len(tags))
	}
	for k, v := range tags {
		s.Tags[k] = v
	}
	c.tables[tableName] = s
	return true
}

// RemoveTags deletes tag keys from tableName under the catalog write lock.
func (c *Catalog) RemoveTags(tableName string, keys []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.tables[tableName]
	if !ok {
		return false
	}
	for _, k := range keys {
		delete(s.Tags, k)
	}
	c.tables[tableName] = s
	return true
}

// Delete removes a TableSchema.
func (c *Catalog) Delete(tableName string) (TableSchema, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.tables[tableName]
	if ok {
		delete(c.tables, tableName)
	}
	return cloneSchema(s), ok
}

// List returns sorted table names.
func (c *Catalog) List() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.tables))
	for k := range c.tables {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// ListAll returns all TableSchemas sorted by Name.
func (c *Catalog) ListAll() []TableSchema {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.tables))
	for k := range c.tables {
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]TableSchema, 0, len(names))
	for _, n := range names {
		out = append(out, cloneSchema(c.tables[n]))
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
