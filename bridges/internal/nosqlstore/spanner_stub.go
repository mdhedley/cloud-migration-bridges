//go:build !nosql_multi_backend

package nosqlstore

import (
	"context"

	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SpannerConfig configures SpannerStore when built with -tags nosql_multi_backend.
type SpannerConfig struct {
	ProjectID     string
	InstanceID    string
	DatabaseID    string
	EmulatorHost  string
	ClientOptions []option.ClientOption
}

// NewSpannerStore fails closed unless compiled with -tags nosql_multi_backend.
func NewSpannerStore(_ context.Context, _ SpannerConfig) (Store, error) {
	return nil, status.Error(
		codes.Unimplemented,
		"SPANNER backend profile requires building with -tags nosql_multi_backend (default binary targets FIRESTORE_ENTERPRISE)",
	)
}
