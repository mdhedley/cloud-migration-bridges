package nosqlstore

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// Config selects and configures the backing nosqlstore.Store driver.
type Config struct {
	Profile             BackendProfile
	ProjectID           string
	FirestoreDatabaseID string
	SpannerInstanceID   string
	SpannerDatabaseID   string
	BigtableInstanceID  string
	BigtableTableName   string
	DriverOverride      string
	Emulators           gcpclient.EmulatorEndpoints
	FaultChecker        *bridgeboot.FaultChecker
	Chaos               FaultConfig
}

// ParseBackendProfile normalizes both runtime and Terraform canonical BACKEND_PROFILE
// identifiers and fails closed on unknown values.
func ParseBackendProfile(raw string) (BackendProfile, error) {
	norm := strings.ToUpper(strings.TrimSpace(raw))
	norm = strings.ReplaceAll(norm, "_", "-")
	switch norm {
	case "", "FIRESTORE-ENTERPRISE", "FIRESTORE-NATIVE", "FIRESTORE":
		return ProfileFirestore, nil
	case "SPANNER", "CLOUD-SPANNER":
		return ProfileSpanner, nil
	case "BIGTABLE", "CLOUD-BIGTABLE":
		return ProfileBigtable, nil
	default:
		return "", fmt.Errorf("nosqlstore: unsupported BACKEND_PROFILE %q", raw)
	}
}

// ConfigFromEnv builds Config from bridgecore.Config and environment variables,
// failing closed if BACKEND_PROFILE is unrecognized.
func ConfigFromEnv(cfg bridgecore.Config, fc *bridgeboot.FaultChecker) (Config, error) {
	profile, err := ParseBackendProfile(os.Getenv("BACKEND_PROFILE"))
	if err != nil {
		return Config{}, err
	}
	return Config{
		Profile:             profile,
		ProjectID:           cfg.GCPProjectID,
		FirestoreDatabaseID: strings.TrimSpace(os.Getenv("FIRESTORE_DATABASE_ID")),
		SpannerInstanceID:   strings.TrimSpace(os.Getenv("SPANNER_INSTANCE_ID")),
		SpannerDatabaseID:   strings.TrimSpace(os.Getenv("SPANNER_DATABASE_ID")),
		BigtableInstanceID:  strings.TrimSpace(os.Getenv("BIGTABLE_INSTANCE_ID")),
		BigtableTableName:   strings.TrimSpace(os.Getenv("BIGTABLE_TABLE_NAME")),
		DriverOverride:      strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER"))),
		Emulators:           cfg.Emulators,
		FaultChecker:        fc,
		Chaos:               FaultConfigFromEnv(),
	}, nil
}

// NewStore instantiates MemoryStore (in Dockerless local mode) or the configured
// Firestore / Spanner / Bigtable Store, wrapped with FaultInjectingStore when active.
func NewStore(ctx context.Context, cfg Config) (Store, error) {
	profile, err := ParseBackendProfile(string(cfg.Profile))
	if err != nil {
		return nil, err
	}

	var base Store
	noEmulators := cfg.Emulators.Firestore == "" && cfg.Emulators.Spanner == "" && cfg.Emulators.Bigtable == ""
	useMemory := cfg.DriverOverride == "memory" ||
		(noEmulators && (cfg.Emulators.MockGCP != "" || cfg.ProjectID == ""))

	if useMemory {
		base = NewMemoryStore()
	} else {
		switch profile {
		case ProfileFirestore:
			base, err = NewFirestoreStore(ctx, FirestoreConfig{
				ProjectID:    cfg.ProjectID,
				DatabaseID:   cfg.FirestoreDatabaseID,
				EmulatorHost: cfg.Emulators.Firestore,
			})
		case ProfileSpanner:
			base, err = NewSpannerStore(ctx, SpannerConfig{
				ProjectID:    cfg.ProjectID,
				InstanceID:   cfg.SpannerInstanceID,
				DatabaseID:   cfg.SpannerDatabaseID,
				EmulatorHost: cfg.Emulators.Spanner,
			})
		case ProfileBigtable:
			base, err = NewBigtableStore(ctx, BigtableConfig{
				ProjectID:    cfg.ProjectID,
				InstanceID:   cfg.BigtableInstanceID,
				TableName:    cfg.BigtableTableName,
				EmulatorHost: cfg.Emulators.Bigtable,
			})
		default:
			return nil, fmt.Errorf("nosqlstore: unsupported BACKEND_PROFILE %q", cfg.Profile)
		}
		if err != nil {
			return nil, err
		}
	}

	chaos := cfg.Chaos
	if !chaos.Enabled() {
		chaos = FaultConfigFromEnv()
	}
	return NewFaultInjectingStoreWithChaos(base, cfg.FaultChecker, chaos), nil
}
