package secretskms

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"maps"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// Azure Key Vault
// ---------------------------------------------------------------------------

func (b *Backend) PutKVSecret(ctx context.Context, name, value, contentType string, enabled bool, tags map[string]string) (*kvSecret, error) {
	_, gcpID := NormalizeSecretName("kv/" + name)
	if b.liveGCP {
		if err := b.liveGCPUpsertSecret(ctx, gcpID, value, true); err != nil {
			return nil, err
		}
	} else if b.mockGCPEndpoint != "" {
		_ = b.mockGCPCreateSecret(ctx, gcpID, value)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now().Unix()
	ver := uuid.NewString()
	s := &kvSecret{
		Name:        name,
		Value:       value,
		ContentType: contentType,
		Enabled:     enabled,
		Version:     ver,
		Created:     now,
		Updated:     now,
		Tags:        maps.Clone(tags),
	}
	b.kvSecrets[name] = s
	cp := *s
	return &cp, nil
}

func (b *Backend) GetKVSecret(name string) (*kvSecret, error) {
	return b.GetKVSecretCtx(context.Background(), name)
}

func (b *Backend) GetKVSecretCtx(ctx context.Context, name string) (*kvSecret, error) {
	if b.liveGCP {
		_, gcpID := NormalizeSecretName("kv/" + name)
		val, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest")
		if err != nil {
			return nil, err
		}
		b.mu.RLock()
		existing := b.kvSecrets[name]
		b.mu.RUnlock()
		now := time.Now().Unix()
		if existing != nil {
			cp := *existing
			cp.Value = val
			return &cp, nil
		}
		return &kvSecret{
			Name:    name,
			Value:   val,
			Enabled: true,
			Version: "latest",
			Created: now,
			Updated: now,
		}, nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	s, ok := b.kvSecrets[name]
	if !ok {
		return nil, errNotFound
	}
	cp := *s
	return &cp, nil
}

func (b *Backend) EnsureKVKey(_ context.Context, name, kty string) (*kvKey, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.kvKeys[name]; ok {
		cp := *existing
		return &cp, nil
	}
	now := time.Now().Unix()
	ver := uuid.NewString()
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	k := &kvKey{
		Name:    name,
		Version: ver,
		EC:      ec,
		Enabled: true,
		Created: now,
		Updated: now,
	}
	if strings.EqualFold(kty, "RSA") {
		rk, _ := rsa.GenerateKey(rand.Reader, 2048)
		k.RSA = rk
		k.EC = nil
	}
	b.kvKeys[name] = k
	cp := *k
	return &cp, nil
}

func (b *Backend) EnsureKVCert(_ context.Context, name string) (*kvCert, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.kvCerts[name]; ok {
		cp := *existing
		return &cp, nil
	}
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
	}
	der, _ := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &ec.PublicKey, ec)
	x5t := sha1.Sum(der)
	now := time.Now().Unix()
	c := &kvCert{
		Name:    name,
		Version: uuid.NewString(),
		CER:     der,
		X5T:     x5t[:],
		Created: now,
		Updated: now,
	}
	b.kvCerts[name] = c
	cp := *c
	return &cp, nil
}

// ---------------------------------------------------------------------------
// Azure App Configuration
// ---------------------------------------------------------------------------

func appCfgKey(key, label string) string {
	return key + "\x00" + label
}

func (b *Backend) ValidateSyncToken(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		var id string
		var sn int64 = -1
		for _, kv := range strings.Split(part, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
			if !ok {
				continue
			}
			switch k {
			case "id":
				id = v
			case "sn":
				parsed, err := strconv.ParseInt(v, 10, 64)
				if err != nil {
					return errInvalidSyncToken
				}
				sn = parsed
			}
		}
		if id != b.syncID || sn > b.syncSeq {
			return errInvalidSyncToken
		}
	}
	return nil
}

func (b *Backend) CurrentSyncToken() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return fmt.Sprintf("id=%s;sn=%d", b.syncID, b.syncSeq)
}

func (b *Backend) PutAppConfigKV(key, label, value, ct, ifMatch, ifNoneMatch string, tags map[string]string) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := appCfgKey(key, label)
	cur, exists := b.appConfig[k]
	if exists && cur.Locked {
		return nil, errLocked
	}
	if ifMatch != "" {
		if !exists || (ifMatch != "*" && strings.Trim(ifMatch, `"`) != strings.Trim(cur.ETag, `"`)) {
			return nil, errPrecondition
		}
	}
	if ifNoneMatch == "*" && exists {
		return nil, errPrecondition
	}
	b.syncSeq++
	entry := &appConfigKV{
		Key:          key,
		Label:        label,
		Value:        value,
		ContentType:  ct,
		ETag:         uuid.NewString(),
		Locked:       false,
		LastModified: time.Now().UTC().Format(time.RFC3339),
		Tags:         maps.Clone(tags),
		Seq:          b.syncSeq,
	}
	b.appConfig[k] = entry
	cp := *entry
	return &cp, nil
}

func (b *Backend) GetAppConfigKV(key, label, ifNoneMatch string) (*appConfigKV, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	entry, ok := b.appConfig[appCfgKey(key, label)]
	if !ok {
		return nil, errNotFound
	}
	if ifNoneMatch != "" && (ifNoneMatch == "*" || strings.Trim(ifNoneMatch, `"`) == strings.Trim(entry.ETag, `"`)) {
		return nil, errNotModified
	}
	cp := *entry
	return &cp, nil
}

func (b *Backend) DeleteAppConfigKV(key, label string) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := appCfgKey(key, label)
	entry, ok := b.appConfig[k]
	if !ok {
		return nil, errNotFound
	}
	if entry.Locked {
		return nil, errLocked
	}
	cp := *entry
	delete(b.appConfig, k)
	b.syncSeq++
	return &cp, nil
}

func (b *Backend) SetAppConfigLock(key, label string, locked bool) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.appConfig[appCfgKey(key, label)]
	if !ok {
		return nil, errNotFound
	}
	entry.Locked = locked
	entry.ETag = uuid.NewString()
	b.syncSeq++
	cp := *entry
	return &cp, nil
}

func (b *Backend) ListAppConfigKVs(keyFilter, labelFilter string) []appConfigKV {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []appConfigKV
	for _, entry := range b.appConfig {
		if keyFilter != "" && keyFilter != "*" && !strings.HasPrefix(entry.Key, strings.TrimSuffix(keyFilter, "*")) {
			continue
		}
		if labelFilter != "" && labelFilter != "*" && entry.Label != labelFilter {
			continue
		}
		out = append(out, *entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
