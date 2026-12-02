package cosmos

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PartitionKeyDef describes a Cosmos container partition key definition.
type PartitionKeyDef struct {
	Paths   []string `json:"paths"`
	Kind    string   `json:"kind"`
	Version int      `json:"version"`
}

// ContainerSchema holds metadata for a provisioned Cosmos DB NoSQL container.
type ContainerSchema struct {
	ID                      string          `json:"id"`
	Database                string          `json:"database,omitempty"`
	PartitionKey            PartitionKeyDef `json:"partitionKey"`
	SinglePartition         bool            `json:"singlePartition,omitempty"`
	DefaultTTL              int64           `json:"defaultTtl,omitempty"`
	ChangeFeedVirtualRanges int             `json:"changeFeedVirtualRanges,omitempty"`
	RID                     string          `json:"_rid,omitempty"`
	CreatedAt               time.Time       `json:"createdAt"`
}

// DatabaseSchema holds metadata for a Cosmos database and its containers.
type DatabaseSchema struct {
	ID         string                     `json:"id"`
	RID        string                     `json:"_rid,omitempty"`
	Containers map[string]ContainerSchema `json:"containers"`
	CreatedAt  time.Time                  `json:"createdAt"`
}

// TableSchema holds metadata for an Azure Table API table.
type TableSchema struct {
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"createdAt"`
}

// Catalog manages provisioned Cosmos databases/containers and Azure Tables.
type Catalog struct {
	mu        sync.RWMutex
	databases map[string]DatabaseSchema
	tables    map[string]TableSchema
	numRanges int
}

// DefaultVirtualRangesFromEnv reads CHANGE_FEED_VIRTUAL_RANGES (defaults to 1
// matching the manifest's single full-keyspace PartitionKeyRange).
func DefaultVirtualRangesFromEnv() int {
	raw := strings.TrimSpace(os.Getenv("CHANGE_FEED_VIRTUAL_RANGES"))
	if raw == "" {
		return 1
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 1
	}
	if n > 16 {
		return 16
	}
	return n
}

// NewDefaultCatalog pre-seeds Cosmos "shop" -> ("orders", "leases") and Azure Table
// "vectable", then merges BRIDGE_COSMOS_CATALOG_JSON / COSMOS_DATABASES_JSON / BRIDGE_COSMOS_TABLES_JSON.
func NewDefaultCatalog() *Catalog {
	now := time.Now().UTC()
	numRanges := DefaultVirtualRangesFromEnv()

	c := &Catalog{
		numRanges: numRanges,
		databases: map[string]DatabaseSchema{
			"shop": {
				ID:        "shop",
				RID:       deterministicRID("db", "shop"),
				CreatedAt: now,
				Containers: map[string]ContainerSchema{
					"orders": {
						ID:       "orders",
						Database: "shop",
						PartitionKey: PartitionKeyDef{
							Paths:   []string{"/pk"},
							Kind:    "Hash",
							Version: 2,
						},
						ChangeFeedVirtualRanges: numRanges,
						RID:                     deterministicRID("coll", "shop", "orders"),
						CreatedAt:               now,
					},
					"leases": {
						ID:       "leases",
						Database: "shop",
						PartitionKey: PartitionKeyDef{
							Paths:   []string{"/id"},
							Kind:    "Hash",
							Version: 2,
						},
						ChangeFeedVirtualRanges: numRanges,
						RID:                     deterministicRID("coll", "shop", "leases"),
						CreatedAt:               now,
					},
				},
			},
		},
		tables: map[string]TableSchema{
			"vectable": {Name: "vectable", CreatedAt: now},
		},
	}

	// Merge optional E2E overrides if present.
	if e2eDB := strings.TrimSpace(os.Getenv("E2E_COSMOS_DB")); e2eDB != "" {
		e2eColl := strings.TrimSpace(os.Getenv("E2E_COSMOS_COLL"))
		if e2eColl == "" {
			e2eColl = "orders"
		}
		c.EnsureContainer(e2eDB, ContainerSchema{
			ID: e2eColl,
			PartitionKey: PartitionKeyDef{
				Paths:   []string{"/pk"},
				Kind:    "Hash",
				Version: 2,
			},
			ChangeFeedVirtualRanges: numRanges,
		})
	}
	if e2eTbl := strings.TrimSpace(os.Getenv("E2E_AZURE_TABLE")); e2eTbl != "" {
		c.EnsureTable(e2eTbl)
	}

	c.loadEnvJSON(now)
	return c
}

type catalogEnvelopeJSON struct {
	Databases map[string]struct {
		Containers map[string]struct {
			PartitionKeyPaths []string `json:"partitionKeyPaths"`
			SnakePKPaths      []string `json:"partition_key_paths"`
			PartitionKey      *struct {
				Paths   []string `json:"paths"`
				Kind    string   `json:"kind"`
				Version int      `json:"version"`
			} `json:"partitionKey"`
			DefaultTTL      int64 `json:"defaultTtl"`
			SnakeDefaultTTL int64 `json:"default_ttl_seconds"`
		} `json:"containers"`
	} `json:"databases"`
	Tables []string `json:"tables"`
}

func (c *Catalog) loadEnvJSON(now time.Time) {
	if raw := strings.TrimSpace(os.Getenv("BRIDGE_COSMOS_CATALOG_JSON")); raw != "" {
		var env catalogEnvelopeJSON
		if json.Unmarshal([]byte(raw), &env) == nil {
			for dbName, dbSpec := range env.Databases {
				c.EnsureDatabase(dbName)
				for collName, collSpec := range dbSpec.Containers {
					paths := collSpec.PartitionKeyPaths
					if len(paths) == 0 {
						paths = collSpec.SnakePKPaths
					}
					kind := "Hash"
					ver := 2
					if collSpec.PartitionKey != nil {
						if len(collSpec.PartitionKey.Paths) > 0 {
							paths = collSpec.PartitionKey.Paths
						}
						if collSpec.PartitionKey.Kind != "" {
							kind = collSpec.PartitionKey.Kind
						}
						if collSpec.PartitionKey.Version > 0 {
							ver = collSpec.PartitionKey.Version
						}
					}
					if len(paths) == 0 {
						paths = []string{"/pk"}
					}
					ttl := collSpec.DefaultTTL
					if ttl == 0 {
						ttl = collSpec.SnakeDefaultTTL
					}
					c.EnsureContainer(dbName, ContainerSchema{
						ID: collName,
						PartitionKey: PartitionKeyDef{
							Paths:   paths,
							Kind:    kind,
							Version: ver,
						},
						DefaultTTL:              ttl,
						ChangeFeedVirtualRanges: c.numRanges,
						CreatedAt:               now,
					})
				}
			}
			for _, tbl := range env.Tables {
				if strings.TrimSpace(tbl) != "" {
					c.EnsureTable(strings.TrimSpace(tbl))
				}
			}
		}
	}

	if raw := strings.TrimSpace(os.Getenv("COSMOS_DATABASES_JSON")); raw != "" {
		var dbMap map[string]struct {
			Containers map[string]struct {
				PartitionKeyPaths []string `json:"partition_key_paths"`
				DefaultTTLSeconds int64    `json:"default_ttl_seconds"`
			} `json:"containers"`
		}
		if json.Unmarshal([]byte(raw), &dbMap) == nil {
			for dbName, dbSpec := range dbMap {
				c.EnsureDatabase(dbName)
				for collName, collSpec := range dbSpec.Containers {
					paths := collSpec.PartitionKeyPaths
					if len(paths) == 0 {
						paths = []string{"/pk"}
					}
					c.EnsureContainer(dbName, ContainerSchema{
						ID: collName,
						PartitionKey: PartitionKeyDef{
							Paths:   paths,
							Kind:    "Hash",
							Version: 2,
						},
						DefaultTTL:              collSpec.DefaultTTLSeconds,
						ChangeFeedVirtualRanges: c.numRanges,
						CreatedAt:               now,
					})
				}
			}
		}
	}

	for _, envKey := range []string{"BRIDGE_COSMOS_TABLES_JSON", "AZURE_TABLES_JSON"} {
		if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" {
			var list []string
			if json.Unmarshal([]byte(raw), &list) == nil {
				for _, t := range list {
					if strings.TrimSpace(t) != "" {
						c.EnsureTable(strings.TrimSpace(t))
					}
				}
			}
		}
	}
}

func (c *Catalog) getDatabaseLocked(db string) (DatabaseSchema, bool) {
	if d, ok := c.databases[db]; ok {
		return d, true
	}
	for _, d := range c.databases {
		if d.RID != "" && d.RID == db {
			return d, true
		}
	}
	return DatabaseSchema{}, false
}

func (c *Catalog) getContainerLocked(dbSchema DatabaseSchema, coll string) (ContainerSchema, bool) {
	if cs, ok := dbSchema.Containers[coll]; ok {
		return cs, true
	}
	for _, cs := range dbSchema.Containers {
		if cs.RID != "" && cs.RID == coll {
			return cs, true
		}
	}
	return ContainerSchema{}, false
}

// Exists implements cpguard.ExistenceChecker for databases ("db"), containers ("db/coll"),
// and Azure tables ("table:<name>" or "<name>").
func (c *Catalog) Exists(_ context.Context, resource string) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	res := strings.TrimSpace(resource)
	if res == "" {
		return false, nil
	}
	if strings.HasPrefix(res, "table:") {
		tbl := strings.TrimPrefix(res, "table:")
		_, ok := c.tables[tbl]
		return ok, nil
	}
	if strings.Contains(res, "/") {
		db, coll, _ := strings.Cut(res, "/")
		dbSchema, ok := c.getDatabaseLocked(db)
		if !ok {
			return false, nil
		}
		_, cok := c.getContainerLocked(dbSchema, coll)
		return cok, nil
	}
	if _, ok := c.getDatabaseLocked(res); ok {
		return true, nil
	}
	_, ok := c.tables[res]
	return ok, nil
}

// GetDatabase returns a Cosmos database schema if registered (by id or _rid).
func (c *Catalog) GetDatabase(db string) (DatabaseSchema, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.getDatabaseLocked(db)
}

// ListDatabases returns all registered Cosmos databases sorted by ID.
func (c *Catalog) ListDatabases() []DatabaseSchema {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]DatabaseSchema, 0, len(c.databases))
	for _, d := range c.databases {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// EnsureDatabase idempotently registers a Cosmos database.
func (c *Catalog) EnsureDatabase(db string) DatabaseSchema {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.getDatabaseLocked(db); ok {
		return existing
	}
	d := DatabaseSchema{
		ID:         db,
		RID:        deterministicRID("db", db),
		Containers: make(map[string]ContainerSchema),
		CreatedAt:  time.Now().UTC(),
	}
	c.databases[db] = d
	return d
}

// DeleteDatabase removes a Cosmos database from the catalog (by id or _rid).
func (c *Catalog) DeleteDatabase(db string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.getDatabaseLocked(db)
	if !ok {
		return false
	}
	delete(c.databases, d.ID)
	return true
}

// GetContainer returns a Cosmos container schema if both database and container exist (by id or _rid).
func (c *Catalog) GetContainer(db, coll string) (ContainerSchema, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	d, ok := c.getDatabaseLocked(db)
	if !ok {
		return ContainerSchema{}, false
	}
	return c.getContainerLocked(d, coll)
}

// ListContainers returns all containers in db sorted by ID (resolving db by id or _rid).
func (c *Catalog) ListContainers(db string) ([]ContainerSchema, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	d, ok := c.getDatabaseLocked(db)
	if !ok {
		return nil, false
	}
	out := make([]ContainerSchema, 0, len(d.Containers))
	for _, cs := range d.Containers {
		out = append(out, cs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, true
}

// EnsureContainer idempotently registers a container under db.
func (c *Catalog) EnsureContainer(db string, spec ContainerSchema) ContainerSchema {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.getDatabaseLocked(db)
	if !ok {
		d = DatabaseSchema{
			ID:         db,
			RID:        deterministicRID("db", db),
			Containers: make(map[string]ContainerSchema),
			CreatedAt:  time.Now().UTC(),
		}
		c.databases[db] = d
	}
	if existing, exists := c.getContainerLocked(d, spec.ID); exists {
		return existing
	}
	if len(spec.PartitionKey.Paths) == 0 || (len(spec.PartitionKey.Paths) == 1 && spec.PartitionKey.Paths[0] == "/_partitionKey") {
		spec.SinglePartition = true
	}
	if len(spec.PartitionKey.Paths) == 0 {
		spec.PartitionKey.Paths = []string{"/pk"}
	}
	if spec.PartitionKey.Kind == "" {
		if len(spec.PartitionKey.Paths) > 1 {
			spec.PartitionKey.Kind = "MultiHash"
		} else {
			spec.PartitionKey.Kind = "Hash"
		}
	}
	if spec.PartitionKey.Version == 0 {
		spec.PartitionKey.Version = 2
	}
	if spec.ChangeFeedVirtualRanges <= 0 {
		spec.ChangeFeedVirtualRanges = c.numRanges
	}
	if spec.RID == "" {
		spec.RID = deterministicRID("coll", d.ID, spec.ID)
	}
	if spec.CreatedAt.IsZero() {
		spec.CreatedAt = time.Now().UTC()
	}
	spec.Database = d.ID
	d.Containers[spec.ID] = spec
	return spec
}

// DeleteContainer removes a container from db (resolving db and coll by id or _rid).
func (c *Catalog) DeleteContainer(db, coll string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.getDatabaseLocked(db)
	if !ok {
		return false
	}
	cs, exists := c.getContainerLocked(d, coll)
	if !exists {
		return false
	}
	delete(d.Containers, cs.ID)
	return true
}

// TableExists reports whether an Azure Table is registered.
func (c *Catalog) TableExists(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.tables[name]
	return ok
}

// ListTables returns all registered Azure Table names sorted.
func (c *Catalog) ListTables() []TableSchema {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]TableSchema, 0, len(c.tables))
	for _, t := range c.tables {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// EnsureTable registers an Azure Table if not already present.
func (c *Catalog) EnsureTable(name string) TableSchema {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.tables[name]; ok {
		return existing
	}
	t := TableSchema{Name: name, CreatedAt: time.Now().UTC()}
	c.tables[name] = t
	return t
}

// DeleteTable deletes an Azure Table from the catalog.
func (c *Catalog) DeleteTable(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.tables[name]; !ok {
		return false
	}
	delete(c.tables, name)
	return true
}
