package manifests

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests/embedded"
)

// EnvOverride describes an official source-SDK endpoint environment variable.
type EnvOverride struct {
	Variable          string `json:"variable"`
	SourceCloud       string `json:"sourceCloud"`
	SidecarDefaultVal string `json:"sidecarDefaultValue"`
	Required          bool   `json:"required"`
	Description       string `json:"description"`
}

// LanguageSDKIdentifier carries AST/import/Stage-2 metadata for one language.
type LanguageSDKIdentifier struct {
	PackageNames                []string `json:"packageNames"`
	ASTImportPatterns           []string `json:"astImportPatterns"`
	ClientInitSignatures        []string `json:"clientInitSignatures"`
	Stage2WrapperPackage        string   `json:"stage2WrapperPackage"`
	NativeEscapeHatchType       string   `json:"nativeEscapeHatchType"`
	Stage2Maturity              string   `json:"stage2Maturity,omitempty"`
	Stage2ImplementedOperations []string `json:"stage2ImplementedOperations,omitempty"`
	Stage2MissingOperations     []string `json:"stage2MissingOperations,omitempty"`
	Stage2CoverageNotes         string   `json:"stage2CoverageNotes,omitempty"`
}

// SDKIdentifiers maps all 5 supported languages.
type SDKIdentifiers struct {
	Python     LanguageSDKIdentifier `json:"python"`
	TypeScript LanguageSDKIdentifier `json:"typescript"`
	Java       LanguageSDKIdentifier `json:"java"`
	CSharp     LanguageSDKIdentifier `json:"csharp"`
	Go         LanguageSDKIdentifier `json:"go"`
}

// ByLanguage returns the LanguageSDKIdentifier for a canonical language name.
func (s SDKIdentifiers) ByLanguage(lang string) (LanguageSDKIdentifier, bool) {
	switch strings.ToLower(lang) {
	case "python":
		return s.Python, true
	case "typescript", "javascript":
		return s.TypeScript, true
	case "java":
		return s.Java, true
	case "csharp":
		return s.CSharp, true
	case "go":
		return s.Go, true
	default:
		return LanguageSDKIdentifier{}, false
	}
}

// OperationEntry describes one source-cloud API operation's compatibility status.
type OperationEntry struct {
	Operation   string `json:"operation"`
	SubService  string `json:"subService"`
	Plane       string `json:"plane"`
	Status      string `json:"status"`
	GCPMapping  string `json:"gcpMapping"`
	Notes       string `json:"notes,omitempty"`
	Remediation string `json:"remediation,omitempty"`
}

// Category0Target describes a native GCP Category 0 replacement target.
// Accepts either a string or an object {targetService, minSdkVersion, guidePath} in JSON.
type Category0Target struct {
	TargetService string `json:"targetService"`
	MinSDKVersion string `json:"minSdkVersion,omitempty"`
	GuidePath     string `json:"guidePath"`
}

// UnmarshalJSON supports both string and structured object Category0Target values.
func (c *Category0Target) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if strings.HasPrefix(trimmed, "\"") {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		c.TargetService = s
		return nil
	}
	type alias Category0Target
	var obj alias
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	*c = Category0Target(obj)
	return nil
}

// KnownLimitation describes a semantic difference and its mitigation.
type KnownLimitation struct {
	ID                       string `json:"id"`
	Severity                 string `json:"severity"`
	Summary                  string `json:"summary"`
	Detail                   string `json:"detail"`
	Mitigation               string `json:"mitigation"`
	ResolvedByStrictEnvelope bool   `json:"resolvedByStrictEnvelope"`
}

// ScalingAlert describes a GCP quota/throughput warning and trigger pattern.
type ScalingAlert struct {
	ID              string `json:"id"`
	Severity        string `json:"severity"`
	Title           string `json:"title"`
	GCPLimitOrQuota string `json:"gcpLimitOrQuota"`
	TriggerPattern  string `json:"triggerPattern"`
	Recommendation  string `json:"recommendation"`
}

// GCPTargetProfile describes a backend profile's GCP services and least-privilege IAM roles.
type GCPTargetProfile struct {
	ProfileID              string   `json:"profileId"`
	Name                   string   `json:"name"`
	GCPServices            []string `json:"gcpServices"`
	LeastPrivilegeIAMRoles []string `json:"leastPrivilegeIamRoles"`
}

// GCPTargets describes default and pluggable GCP backend profiles in a manifest.
type GCPTargets struct {
	DefaultProfile    GCPTargetProfile   `json:"defaultProfile"`
	PluggableProfiles []GCPTargetProfile `json:"pluggableProfiles"`
}

// Manifest mirrors manifests/schema.json.
type Manifest struct {
	ManifestVersion  string            `json:"manifestVersion"`
	BridgeID         string            `json:"bridgeId"`
	DisplayName      string            `json:"displayName"`
	SpecPaths        []string          `json:"specPaths"`
	TerraformModules []string          `json:"terraformModules"`
	Tier             string            `json:"tier"`
	SourceCloud      string            `json:"sourceCloud"`
	SourceService    string            `json:"sourceService"`
	LifecycleStatus  string            `json:"lifecycleStatus,omitempty"`
	Category0Target  *Category0Target  `json:"category0Target,omitempty"`
	EnvOverrides     []EnvOverride     `json:"envOverrides"`
	GCPTargets       GCPTargets        `json:"gcpTargets"`
	SDKIdentifiers   SDKIdentifiers    `json:"sdkIdentifiers"`
	Operations       []OperationEntry  `json:"operations"`
	KnownLimitations []KnownLimitation `json:"knownLimitations"`
	ScalingAlerts    []ScalingAlert    `json:"scalingAlerts"`
}

// LoadResult contains loaded compatibility manifests along with deterministic provenance metadata.
type LoadResult struct {
	Manifests []Manifest
	Source    string
	SHA256    string
}

// Load resolves compatibility manifests using LoadWithMetadata and returns only the manifests.
func Load(explicitDir, targetPath string) ([]Manifest, error) {
	res, err := LoadWithMetadata(explicitDir, targetPath)
	if err != nil {
		return nil, err
	}
	return res.Manifests, nil
}

// LoadWithMetadata resolves compatibility manifests in strict priority order:
// 1. explicitDir (or BRIDGE_COMPASS_MANIFESTS_DIR) when explicitly configured
// 2. embedded go:embed snapshot (never walks targetPath, cwd, or executable directories)
func LoadWithMetadata(explicitDir, _ string) (*LoadResult, error) {
	dir := strings.TrimSpace(explicitDir)
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("BRIDGE_COMPASS_MANIFESTS_DIR"))
	}
	if dir != "" {
		absDir, err := filepath.Abs(dir)
		if err != nil {
			return nil, fmt.Errorf("manifests directory %q: %w", dir, err)
		}
		ms, digest, err := loadFromOSDir(absDir)
		if err != nil {
			return nil, err
		}
		return &LoadResult{
			Manifests: ms,
			Source:    "dir:" + absDir,
			SHA256:    digest,
		}, nil
	}

	ms, digest, err := loadFromFS(embedded.FS, ".")
	if err != nil {
		return nil, err
	}
	return &LoadResult{
		Manifests: ms,
		Source:    "embedded",
		SHA256:    digest,
	}, nil
}

func loadFromOSDir(dir string) ([]Manifest, string, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, "", fmt.Errorf("manifests directory %q: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, "", fmt.Errorf("manifests path %q is not a directory", dir)
	}
	return loadFromFS(os.DirFS(dir), ".")
}

func loadFromFS(fsys fs.FS, root string) ([]Manifest, string, error) {
	entries, err := fs.ReadDir(fsys, root)
	if err != nil {
		return nil, "", fmt.Errorf("read manifests: %w", err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".manifest.json") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, "", fmt.Errorf("no *.manifest.json files found")
	}

	hasher := sha256.New()
	out := make([]Manifest, 0, len(names))
	for _, name := range names {
		p := name
		if root != "." {
			p = root + "/" + name
		}
		raw, err := fs.ReadFile(fsys, p)
		if err != nil {
			return nil, "", fmt.Errorf("read manifest %s: %w", name, err)
		}
		_, _ = hasher.Write([]byte(name))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write(raw)
		_, _ = hasher.Write([]byte{0})
		var m Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, "", fmt.Errorf("parse manifest %s: %w", name, err)
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].BridgeID < out[j].BridgeID
	})
	return out, hex.EncodeToString(hasher.Sum(nil)), nil
}
