package bridgecore

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

type tlsMaterial struct {
	tlsConfig *tls.Config
	certPEM   []byte
}

func resolveTLSMaterial(cfg Config) (*tlsMaterial, error) {
	certFile := strings.TrimSpace(cfg.TLS.CertFile)
	keyFile := strings.TrimSpace(cfg.TLS.KeyFile)

	if (certFile != "") != (keyFile != "") {
		return nil, fmt.Errorf("bridgecore: %s and %s must both be set when configuring explicit TLS certificates", EnvTLSCertFile, EnvTLSKeyFile)
	}

	if certFile != "" {
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("bridgecore: load TLS keypair (%s, %s): %w", certFile, keyFile, err)
		}
		if len(pair.Certificate) == 0 {
			return nil, errors.New("bridgecore: loaded TLS keypair contains no certificates")
		}
		var pemBuf bytes.Buffer
		for _, der := range pair.Certificate {
			if err := pem.Encode(&pemBuf, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
				return nil, fmt.Errorf("bridgecore: encode TLS certificate PEM: %w", err)
			}
		}
		return &tlsMaterial{
			tlsConfig: &tls.Config{
				Certificates: []tls.Certificate{pair},
				MinVersion:   tls.VersionTLS12,
				NextProtos:   []string{"h2", "http/1.1"},
			},
			certPEM: pemBuf.Bytes(),
		}, nil
	}

	if !cfg.TLS.AutoSelfSigned {
		return nil, nil
	}

	isLoopback, err := auth.IsLoopbackListenAddr(cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	if !isLoopback {
		return nil, fmt.Errorf(
			"%w: listen_addr=%q; bind to 127.0.0.1:<port>, [::1]:<port>, or localhost:<port>, or supply %s and %s",
			ErrNonLoopbackAutoTLS, cfg.ListenAddr, EnvTLSCertFile, EnvTLSKeyFile,
		)
	}

	return generateLoopbackSelfSignedTLS(cfg.ListenAddr)
}

func generateLoopbackSelfSignedTLS(listenAddr string) (*tlsMaterial, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("bridgecore: generate ECDSA P-256 key: %w", err)
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("bridgecore: generate certificate serial: %w", err)
	}
	if serial.Sign() <= 0 {
		serial = big.NewInt(1)
	}

	ips := []net.IP{
		net.ParseIP("127.0.0.1"),
		net.ParseIP("::1"),
	}
	if extraIP, ok := parseListenIP(listenAddr); ok && extraIP.Unmap().IsLoopback() {
		stdIP := net.IP(extraIP.Unmap().AsSlice())
		seen := false
		for _, existing := range ips {
			if existing.Equal(stdIP) {
				seen = true
				break
			}
		}
		if !seen {
			ips = append(ips, stdIP)
		}
	}

	now := time.Now().UTC()
	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "127.0.0.1",
			Organization: []string{"cloud-migration-bridges-local-dev"},
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           ips,
	}

	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, fmt.Errorf("bridgecore: create self-signed certificate: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if len(certPEM) == 0 {
		return nil, errors.New("bridgecore: failed to encode self-signed certificate PEM")
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("bridgecore: parse generated self-signed certificate: %w", err)
	}

	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        leaf,
	}

	return &tlsMaterial{
		tlsConfig: &tls.Config{
			Certificates: []tls.Certificate{tlsCert},
			MinVersion:   tls.VersionTLS12,
			NextProtos:   []string{"h2", "http/1.1"},
		},
		certPEM: certPEM,
	}, nil
}

func parseListenIP(listenAddr string) (netip.Addr, bool) {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		return netip.Addr{}, false
	}
	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	} else if strings.HasPrefix(addr, "[") && strings.HasSuffix(addr, "]") {
		host = addr[1 : len(addr)-1]
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return netip.Addr{}, false
	}
	return ip, true
}
