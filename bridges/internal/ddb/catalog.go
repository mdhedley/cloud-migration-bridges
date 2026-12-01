package ddb

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

// KeyAttr describes a DynamoDB partition or sort key attribute.
type KeyAttr = ddbcore.KeyAttr

// IndexSchema describes a DynamoDB GSI or LSI.
type IndexSchema = ddbcore.IndexSchema

// TableSchema holds the schema and metadata for a provisioned DynamoDB table.
type TableSchema = ddbcore.TableSchema

// Catalog manages provisioned DynamoDB table schemas (pre-seeded for E2E & local dev,
// plus optional BRIDGE_DDB_TABLES_JSON / DDB_TABLES_JSON overrides).
type Catalog struct {
	mu     sync.RWMutex
	tables map[string]TableSchema
}

// NewDefaultCatalog initializes the catalog with Orders (with GSI1 + Streams)
// and LedgerNumSK (numeric SK + Streams), plus optional BRIDGE_DDB_TABLES_JSON / DDB_TABLES_JSON env overrides.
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
