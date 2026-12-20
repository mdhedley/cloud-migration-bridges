package secretskms

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// AWS SSM Parameter Store
// ---------------------------------------------------------------------------

func (b *Backend) PutParameter(ctx context.Context, name, value, pType string, overwrite bool, desc string) (map[string]any, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errInvalidRequest
	}
	if pType == "" {
		pType = "String"
	}
	b.mu.Lock()
	if cur, ok := b.params[name]; ok && !cur.Deleted && !overwrite {
		b.mu.Unlock()
		return nil, errAlreadyExists
	}
	var ver int64 = 1
	if cur, ok := b.params[name]; ok {
		ver = cur.Version + 1
	}
	b.mu.Unlock()

	if b.liveGCP {
		if pType == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			if err := b.liveGCPUpsertSecret(ctx, gcpID, value, overwrite); err != nil {
				return nil, err
			}
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			if err := b.liveGCPPutParameter(ctx, pmID, value, overwrite); err != nil {
				return nil, err
			}
		}
	} else if b.mockGCPEndpoint != "" {
		if pType == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			_ = b.mockGCPCreateSecret(ctx, gcpID, value)
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			_ = b.mockGCPPutParameter(ctx, pmID, value)
		}
	}
	p := &ssmParam{
		Name:        name,
		Type:        pType,
		Value:       value,
		Version:     ver,
		LastMod:     time.Now().Unix(),
		Description: desc,
		Tier:        "Standard",
	}
	b.mu.Lock()
	b.params[name] = p
	b.mu.Unlock()
	return map[string]any{
		"Version": ver,
		"Tier":    "Standard",
	}, nil
}

func (b *Backend) GetParameter(ctx context.Context, name string, withDecryption bool) (map[string]any, error) {
	b.mu.RLock()
	p, ok := b.params[name]
	var cp ssmParam
	if ok && !p.Deleted {
		cp = *p
	}
	b.mu.RUnlock()

	if b.liveGCP {
		if !ok || p.Deleted {
			// Cold-start lookup: try Parameter Manager first, then Secret Manager SecureString.
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			if val, err := b.liveGCPGetParameter(ctx, pmID); err == nil {
				cp = ssmParam{Name: name, Type: "String", Value: val, Version: 1, LastMod: time.Now().Unix(), Tier: "Standard"}
				return map[string]any{"Parameter": formatSSMParam(cp, val)}, nil
			}
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			if remote, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest"); err == nil {
				cp = ssmParam{Name: name, Type: "SecureString", Value: remote, Version: 1, LastMod: time.Now().Unix(), Tier: "Standard"}
				val := remote
				if !withDecryption {
					val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
				}
				return map[string]any{"Parameter": formatSSMParam(cp, val)}, nil
			} else {
				return nil, err
			}
		}
		val := cp.Value
		if cp.Type == "SecureString" {
			if !withDecryption {
				val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
			} else {
				_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
				remote, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest")
				if err != nil {
					return nil, err
				}
				val = remote
			}
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			remote, err := b.liveGCPGetParameter(ctx, pmID)
			if err != nil {
				return nil, err
			}
			val = remote
		}
		return map[string]any{
			"Parameter": formatSSMParam(cp, val),
		}, nil
	}

	if !ok || p.Deleted {
		return nil, errNotFound
	}

	val := cp.Value
	if cp.Type == "SecureString" {
		if !withDecryption {
			val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
		} else if b.mockGCPEndpoint != "" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			remote, err := b.mockGCPAccessSecretVersion(ctx, gcpID, "latest")
			if errors.Is(err, errAccessDenied) {
				return nil, err
			}
			if err == nil && remote != "" {
				val = remote
			}
		}
	}
	return map[string]any{
		"Parameter": formatSSMParam(cp, val),
	}, nil
}

func (b *Backend) GetParametersByPath(path string, recursive, withDecryption bool) []map[string]any {
	normPath := strings.TrimRight(path, "/")
	prefix := normPath + "/"
	if normPath == "" {
		prefix = "/"
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	var names []string
	for name, p := range b.params {
		if p.Deleted || !strings.HasPrefix(name, prefix) {
			continue
		}
		rest := strings.TrimPrefix(name, prefix)
		if !recursive && strings.Contains(rest, "/") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		p := b.params[n]
		val := p.Value
		if p.Type == "SecureString" && !withDecryption {
			val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + p.Name))
		}
		out = append(out, formatSSMParam(*p, val))
	}
	return out
}

func (b *Backend) DeleteParameter(name string) error {
	return b.DeleteParameterCtx(context.Background(), name)
}

func (b *Backend) DeleteParameterCtx(ctx context.Context, name string) error {
	b.mu.Lock()
	p, ok := b.params[name]
	if ok && !p.Deleted {
		delete(b.params, name)
	}
	b.mu.Unlock()

	if b.liveGCP {
		if ok && p.Type == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			return b.liveGCPDeleteSecret(ctx, gcpID)
		}
		pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
		return b.liveGCPDeleteParameter(ctx, pmID)
	}
	if !ok || p.Deleted {
		return errNotFound
	}
	return nil
}

func formatSSMParam(p ssmParam, val string) map[string]any {
	return map[string]any{
		"Name":             p.Name,
		"Type":             p.Type,
		"Value":            val,
		"Version":          p.Version,
		"LastModifiedDate": p.LastMod,
		"ARN":              fmt.Sprintf("arn:aws:ssm:us-east-1:000000000000:parameter/%s", strings.TrimPrefix(p.Name, "/")),
		"DataType":         "text",
	}
}
