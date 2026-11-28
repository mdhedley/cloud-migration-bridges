//go:build !nosql_multi_backend

package nosqlstore

import (
	"context"

	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BigtableConfig configures BigtableStore when built with -tags nosql_multi_backend.
type BigtableConfig struct {
	ProjectID     string
	InstanceID    string
	TableName     string
	EmulatorHost  string
	ClientOptions []option.ClientOption
}

// NewBigtableStore fails closed unless compiled with -tags nosql_multi_backend.
func NewBigtableStore(_ context.Context, _ BigtableConfig) (Store, error) {
	return nil, status.Error(
		codes.Unimplemented,
		"BIGTABLE backend profile requires building with -tags nosql_multi_backend (default binary targets FIRESTORE_ENTERPRISE)",
	)
}
