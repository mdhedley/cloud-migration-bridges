//go:build nosql_multi_backend

package nosqlstore

import (
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestSpannerAndBigtableADCBearerCredentialsWiring(t *testing.T) {
	assertADCBearerWiring(t, "spanner", gcpclient.EnvSpannerEmulator, defaultSpannerDialOptions)
	assertADCBearerWiring(t, "bigtable", gcpclient.EnvBigtableEmulator, defaultBigtableDialOptions)
}
