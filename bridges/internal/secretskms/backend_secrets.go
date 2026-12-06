package secretskms

import (
	"context"
	"maps"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// AWS Secrets Manager
// ---------------------------------------------------------------------------

func (b *Backend) CreateSecret(ctx context.Context, name, secretStr, desc string, tags map[string]string, clientToken string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(name)
	if awsName == "" {
		return nil, errInvalidRequest
	}
	b.mu.Lock()
	if existing, ok := b.secrets[awsName]; ok && !existing.Deleted {
		b.mu.Unlock()
		return nil, errAlreadyExists
	}
	b.mu.Unlock()

	if b.liveGCP {
		if err := b.liveGCPCreateSecret(ctx, gcpID, secretStr); err != nil {
			return nil, err
		}
	} else if b.mockGCPEndpoint != "" {
		_ = b.mockGCPCreateSecret(ctx, gcpID, secretStr)
	}

	verID := clientToken
	if verID == "" {
		verID = uuid.NewString()
	}
	now := time.Now().Unix()
	arn := randomARN("secretsmanager", "secret", awsName)
	sec := &smSecret{
		Name:        awsName,
		GCPID:       gcpID,
		ARN:         arn,
		Description: desc,
		Tags:        maps.Clone(tags),
		Versions: []*smVersion{{
			VersionID: verID,
			Value:     secretStr,
			Created:   now,
			Stages:    []string{"AWSCURRENT"},
		}},
	}
	b.mu.Lock()
	b.secrets[awsName] = sec
	b.mu.Unlock()
	return map[string]any{
		"ARN":       arn,
		"Name":      awsName,
		"VersionId": verID,
	}, nil
}

func (b *Backend) PutSecretValue(ctx context.Context, secretID, secretStr, clientToken string, stages []string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if awsName == "" {
		return nil, errInvalidRequest
	}

	if b.liveGCP {
		if err := b.liveGCPAddSecretVersion(ctx, gcpID, secretStr); err != nil {
			return nil, err
		}
	} else {
		b.mu.RLock()
		sec, ok := b.secrets[awsName]
		b.mu.RUnlock()
		if !ok || sec.Deleted {
			return nil, errNotFound
		}
		if b.mockGCPEndpoint != "" {
			_ = b.mockGCPAddSecretVersion(ctx, gcpID, secretStr)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec = &smSecret{
			Name:  awsName,
			GCPID: gcpID,
			ARN:   randomARN("secretsmanager", "secret", awsName),
		}
		b.secrets[awsName] = sec
	} else if sec.Deleted {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec.Deleted = false
	}
	verID := clientToken
	if verID == "" {
		verID = uuid.NewString()
	}
	if len(stages) == 0 {
		stages = []string{"AWSCURRENT"}
	}
	for _, v := range sec.Versions {
		var kept []string
		for _, st := range v.Stages {
			if st == "AWSCURRENT" {
				kept = append(kept, "AWSPREVIOUS")
			} else if st != "AWSPREVIOUS" {
				kept = append(kept, st)
			}
		}
		v.Stages = kept
	}
	nv := &smVersion{
		VersionID: verID,
		Value:     secretStr,
		Created:   time.Now().Unix(),
		Stages:    append([]string(nil), stages...),
	}
	sec.Versions = append([]*smVersion{nv}, sec.Versions...)
	return map[string]any{
		"ARN":           sec.ARN,
		"Name":          sec.Name,
		"VersionId":     verID,
		"VersionStages": nv.Stages,
	}, nil
}

func (b *Backend) GetSecretValue(ctx context.Context, secretID, versionID, stage string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if awsName == "" {
		return nil, errInvalidRequest
	}
	if b.liveGCP {
		ver := "latest"
		wantStage := stage
		if wantStage == "" {
			wantStage = "AWSCURRENT"
		}
		b.mu.RLock()
		sec := b.secrets[awsName]
		arn := randomARN("secretsmanager", "secret", awsName)
		vid := versionID
		created := time.Now().Unix()
		stages := []string{wantStage}
		if sec != nil {
			arn = sec.ARN
			if versionID != "" {
				for idx, v := range sec.Versions {
					if v.VersionID == versionID {
						ver = strconv.Itoa(len(sec.Versions) - idx)
						created = v.Created
						stages = append([]string(nil), v.Stages...)
						break
					}
				}
			} else if wantStage == "AWSPREVIOUS" && len(sec.Versions) >= 2 {
				ver = strconv.Itoa(len(sec.Versions) - 1)
				vid = sec.Versions[1].VersionID
				created = sec.Versions[1].Created
				stages = append([]string(nil), sec.Versions[1].Stages...)
			} else if len(sec.Versions) > 0 {
				vid = sec.Versions[0].VersionID
				created = sec.Versions[0].Created
				stages = append([]string(nil), sec.Versions[0].Stages...)
			}
		}
		b.mu.RUnlock()

		remoteVal, err := b.liveGCPAccessSecretVersion(ctx, gcpID, ver)
		if err != nil {
			return nil, err
		}
		if vid == "" {
			vid = ver
		}
		return map[string]any{
			"ARN":           arn,
			"Name":          awsName,
			"SecretString":  remoteVal,
			"VersionId":     vid,
			"VersionStages": stages,
			"CreatedDate":   created,
		}, nil
	}

	b.mu.RLock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted || len(sec.Versions) == 0 {
		b.mu.RUnlock()
		return nil, errNotFound
	}
	var match *smVersion
	if versionID != "" {
		for _, v := range sec.Versions {
			if v.VersionID == versionID {
				match = v
				break
			}
		}
	} else {
		wantStage := stage
		if wantStage == "" {
			wantStage = "AWSCURRENT"
		}
		for _, v := range sec.Versions {
			for _, st := range v.Stages {
				if st == wantStage {
					match = v
					break
				}
			}
			if match != nil {
				break
			}
		}
	}
	if match == nil {
		b.mu.RUnlock()
		return nil, errNotFound
	}
	val := match.Value
	arn := sec.ARN
	name := sec.Name
	vid := match.VersionID
	created := match.Created
	stages := append([]string(nil), match.Stages...)
	b.mu.RUnlock()

	// Exercise real mockgcp Secret Manager access path on cold load when stage == AWSCURRENT or default.
	if b.mockGCPEndpoint != "" && (stage == "" || stage == "AWSCURRENT") && versionID == "" {
		if remoteVal, err := b.mockGCPAccessSecretVersion(ctx, gcpID, "latest"); err == nil && remoteVal != "" {
			val = remoteVal
		}
	}

	return map[string]any{
		"ARN":           arn,
		"Name":          name,
		"SecretString":  val,
		"VersionId":     vid,
		"VersionStages": stages,
		"CreatedDate":   created,
	}, nil
}

func (b *Backend) DescribeSecret(secretID string) (map[string]any, error) {
	return b.DescribeSecretCtx(context.Background(), secretID)
}

func (b *Backend) DescribeSecretCtx(ctx context.Context, secretID string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	b.mu.RLock()
	sec, ok := b.secrets[awsName]
	b.mu.RUnlock()
	if !ok && b.liveGCP {
		if err := b.liveGCPDescribeSecret(ctx, gcpID); err != nil {
			return nil, err
		}
		return map[string]any{
			"ARN":                randomARN("secretsmanager", "secret", awsName),
			"Name":               awsName,
			"Description":        "",
			"VersionIdsToStages": map[string][]string{"latest": {"AWSCURRENT"}},
		}, nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	sec, ok = b.secrets[awsName]
	if !ok {
		return nil, errNotFound
	}
	v2s := make(map[string][]string, len(sec.Versions))
	for _, v := range sec.Versions {
		if len(v.Stages) > 0 {
			v2s[v.VersionID] = append([]string(nil), v.Stages...)
		}
	}
	out := map[string]any{
		"ARN":                sec.ARN,
		"Name":               sec.Name,
		"Description":        sec.Description,
		"VersionIdsToStages": v2s,
	}
	if sec.Deleted {
		out["DeletedDate"] = sec.DeletionAt
	}
	return out, nil
}

func (b *Backend) DeleteSecret(ctx context.Context, secretID string, force bool) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if b.liveGCP && force {
		if err := b.liveGCPDeleteSecret(ctx, gcpID); err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec = &smSecret{
			Name:  awsName,
			GCPID: gcpID,
			ARN:   randomARN("secretsmanager", "secret", awsName),
		}
	}
	delAt := time.Now().Add(7 * 24 * time.Hour).Unix()
	if force {
		delAt = time.Now().Unix()
		delete(b.secrets, awsName)
		if b.mockGCPEndpoint != "" {
			_ = b.mockGCPDeleteSecret(ctx, gcpID)
		}
	} else {
		sec.Deleted = true
		sec.DeletionAt = delAt
	}
	return map[string]any{
		"ARN":          sec.ARN,
		"Name":         sec.Name,
		"DeletionDate": delAt,
	}, nil
}

func (b *Backend) ListSecrets() []map[string]any {
	return b.ListSecretsCtx(context.Background())
}

func (b *Backend) ListSecretsCtx(ctx context.Context) []map[string]any {
	if b.liveGCP {
		if remote, err := b.liveGCPListSecrets(ctx); err == nil {
			return remote
		}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	var list []map[string]any
	for _, sec := range b.secrets {
		if sec.Deleted {
			continue
		}
		list = append(list, map[string]any{
			"ARN":         sec.ARN,
			"Name":        sec.Name,
			"Description": sec.Description,
		})
	}
	return list
}
