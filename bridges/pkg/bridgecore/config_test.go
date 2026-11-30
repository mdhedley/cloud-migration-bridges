package bridgecore

import "testing"

func TestMaxResidualScanDocsConfigFromLookupAndValidate(t *testing.T) {
	// Default when unset.
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.MaxResidualScanDocs != DefaultMaxResidualScanDocs || cfg.UnlimitedResidualScan {
		t.Fatalf("unset defaults = (%d, %v), want (%d, false)", cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan, DefaultMaxResidualScanDocs)
	}

	// Empty string keeps default.
	cfg, err = ConfigFromLookup(func(k string) (string, bool) {
		if k == EnvMaxResidualScanDocs {
			return "   ", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("ConfigFromLookup(empty): %v", err)
	}
	if cfg.MaxResidualScanDocs != DefaultMaxResidualScanDocs || cfg.UnlimitedResidualScan {
		t.Fatalf("empty defaults = (%d, %v), want (%d, false)", cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan, DefaultMaxResidualScanDocs)
	}

	// Explicit "0" enables unlimited residual scan.
	cfg, err = ConfigFromLookup(func(k string) (string, bool) {
		if k == EnvMaxResidualScanDocs {
			return "0", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("ConfigFromLookup(0): %v", err)
	}
	if cfg.MaxResidualScanDocs != 0 || !cfg.UnlimitedResidualScan {
		t.Fatalf("zero = (%d, %v), want (0, true)", cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan)
	}

	// Positive integer overrides default.
	cfg, err = ConfigFromLookup(func(k string) (string, bool) {
		if k == EnvMaxResidualScanDocs {
			return "2500", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("ConfigFromLookup(2500): %v", err)
	}
	if cfg.MaxResidualScanDocs != 2500 || cfg.UnlimitedResidualScan {
		t.Fatalf("2500 = (%d, %v), want (2500, false)", cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan)
	}

	// Negative or invalid integer fails closed.
	for _, bad := range []string{"-1", "-100", "abc", "12.5"} {
		_, err := ConfigFromLookup(func(k string) (string, bool) {
			if k == EnvMaxResidualScanDocs {
				return bad, true
			}
			return "", false
		})
		if err == nil {
			t.Errorf("expected error for %s=%q", EnvMaxResidualScanDocs, bad)
		}
	}

	// Direct Config.Validate() catches negative or inconsistent UnlimitedResidualScan.
	if err := (Config{MaxResidualScanDocs: -5}).Validate(); err == nil {
		t.Error("expected Validate() to fail for negative MaxResidualScanDocs")
	}
	if err := (Config{MaxResidualScanDocs: 100, UnlimitedResidualScan: true}).Validate(); err == nil {
		t.Error("expected Validate() to fail when UnlimitedResidualScan=true with MaxResidualScanDocs!=0")
	}
}
