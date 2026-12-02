package bridgecore

import (
	"errors"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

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

func TestTLSConfigFromLookupAndValidation(t *testing.T) {
	// Default has TLS disabled.
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.TLS.AutoSelfSigned || cfg.TLS.CertFile != "" || cfg.TLS.KeyFile != "" || cfg.TLS.Enabled() {
		t.Fatalf("unexpected default TLS config: %+v", cfg.TLS)
	}

	// Invalid bool for BRIDGE_TLS_AUTO_SELF_SIGNED fails closed.
	_, err = ConfigFromLookup(func(k string) (string, bool) {
		if k == EnvTLSAutoSelfSigned {
			return "notabool", true
		}
		return "", false
	})
	if err == nil {
		t.Fatal("expected error for invalid BRIDGE_TLS_AUTO_SELF_SIGNED")
	}

	// Mismatched cert/key fails closed.
	for _, env := range []map[string]string{
		{EnvTLSCertFile: "/tmp/cert.pem"},
		{EnvTLSKeyFile: "/tmp/key.pem"},
	} {
		_, err := ConfigFromLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		if err == nil {
			t.Errorf("expected error for mismatched TLS files %+v", env)
		}
	}

	// BRIDGE_TLS_AUTO_SELF_SIGNED=true without cert/key fails closed on non-loopback addresses.
	for _, nonLoopback := range []string{"0.0.0.0:8082", ":8082", "[::]:8082", "10.0.0.5:8082", "bridge.internal:8082"} {
		_, err := ConfigFromLookup(func(k string) (string, bool) {
			switch k {
			case auth.EnvListenAddr:
				return nonLoopback, true
			case EnvTLSAutoSelfSigned:
				return "true", true
			default:
				return "", false
			}
		})
		if !errors.Is(err, ErrNonLoopbackAutoTLS) {
			t.Errorf("listenAddr=%q: got err=%v, want ErrNonLoopbackAutoTLS", nonLoopback, err)
		}
	}

	// BRIDGE_TLS_AUTO_SELF_SIGNED=true succeeds on loopback addresses.
	for _, loopback := range []string{"127.0.0.1:8082", "[::1]:8082", "localhost:8082", "127.0.0.2:8082"} {
		cfg, err := ConfigFromLookup(func(k string) (string, bool) {
			switch k {
			case auth.EnvListenAddr:
				return loopback, true
			case EnvTLSAutoSelfSigned:
				return "true", true
			default:
				return "", false
			}
		})
		if err != nil {
			t.Errorf("loopback listenAddr=%q failed: %v", loopback, err)
		}
		if !cfg.TLS.AutoSelfSigned || !cfg.TLS.Enabled() {
			t.Errorf("loopback listenAddr=%q TLS not enabled: %+v", loopback, cfg.TLS)
		}
	}

	// Explicit cert/key on non-loopback is allowed even if AutoSelfSigned is set.
	cfg, err = ConfigFromLookup(func(k string) (string, bool) {
		switch k {
		case auth.EnvListenAddr:
			return "0.0.0.0:8082", true
		case EnvTLSCertFile:
			return "/etc/ssl/bridge.crt", true
		case EnvTLSKeyFile:
			return "/etc/ssl/bridge.key", true
		case EnvTLSAutoSelfSigned:
			return "true", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("explicit cert/key on non-loopback failed: %v", err)
	}
	if cfg.TLS.CertFile != "/etc/ssl/bridge.crt" || cfg.TLS.KeyFile != "/etc/ssl/bridge.key" {
		t.Fatalf("unexpected explicit TLS config: %+v", cfg.TLS)
	}
}
