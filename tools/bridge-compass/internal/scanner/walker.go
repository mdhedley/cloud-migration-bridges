package scanner

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

var skipDirs = map[string]bool{
	".git":          true,
	".agents":       true,
	"node_modules":  true,
	".venv":         true,
	"venv":          true,
	"vendor":        true,
	"dist":          true,
	"build":         true,
	"target":        true,
	"bin":           true,
	"obj":           true,
	".terraform":    true,
	"__pycache__":   true,
	".pytest_cache": true,
	".gradle":       true,
	".idea":         true,
	".vs":           true,
}

var skipExts = map[string]bool{
	".bin": true, ".exe": true, ".dll": true, ".so": true, ".dylib": true,
	".a": true, ".o": true, ".class": true, ".jar": true, ".pyc": true,
	".pyo": true, ".png": true, ".jpg": true, ".jpeg": true, ".gif": true,
	".webp": true, ".pdf": true, ".zip": true, ".gz": true, ".tar": true,
	".wasm": true, ".lock": true,
}

type SourceFile struct {
	AbsPath  string
	RelPath  string
	Language string
	Content  []byte
}

// WalkFiles validates targetPath and returns sorted, non-binary source/IaC files.
func WalkFiles(targetPath string) ([]SourceFile, error) {
	info, err := os.Stat(targetPath)
	if err != nil {
		return nil, fmt.Errorf("path %q does not exist: %w", targetPath, err)
	}

	absRoot, err := filepath.Abs(targetPath)
	if err != nil {
		return nil, fmt.Errorf("resolve path %q: %w", targetPath, err)
	}

	var files []SourceFile
	if !info.IsDir() {
		sf, ok, err := readIfSource(absRoot, filepath.Base(absRoot))
		if err != nil {
			return nil, err
		}
		if ok {
			files = append(files, sf)
		}
		return files, nil
	}

	err = filepath.WalkDir(absRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		name := d.Name()
		if d.IsDir() {
			if path != absRoot && skipDirs[strings.ToLower(name)] {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(absRoot, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		sf, ok, err := readIfSource(path, rel)
		if err != nil {
			return err
		}
		if ok {
			files = append(files, sf)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].RelPath < files[j].RelPath
	})
	return files, nil
}

func readIfSource(absPath, relPath string) (SourceFile, bool, error) {
	ext := strings.ToLower(filepath.Ext(absPath))
	if skipExts[ext] {
		return SourceFile{}, false, nil
	}

	f, err := os.Open(absPath)
	if err != nil {
		return SourceFile{}, false, fmt.Errorf("open %s: %w", relPath, err)
	}
	defer f.Close()

	var head [8192]byte
	n, err := f.Read(head[:])
	if err != nil && err != io.EOF {
		return SourceFile{}, false, fmt.Errorf("read %s: %w", relPath, err)
	}
	if bytes.IndexByte(head[:n], 0) >= 0 {
		return SourceFile{}, false, nil
	}

	rest, err := io.ReadAll(io.LimitReader(f, 4<<20))
	if err != nil {
		return SourceFile{}, false, fmt.Errorf("read %s: %w", relPath, err)
	}
	if bytes.IndexByte(rest, 0) >= 0 {
		return SourceFile{}, false, nil
	}
	content := make([]byte, n+len(rest))
	copy(content, head[:n])
	copy(content[n:], rest)

	lang := classifyLanguage(ext, content)
	if lang == "" {
		return SourceFile{}, false, nil
	}
	return SourceFile{
		AbsPath:  absPath,
		RelPath:  relPath,
		Language: lang,
		Content:  content,
	}, true, nil
}

func classifyLanguage(ext string, content []byte) string {
	switch ext {
	case ".py":
		return "python"
	case ".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs":
		return "typescript"
	case ".java":
		return "java"
	case ".cs":
		return "csharp"
	case ".go":
		return "go"
	case ".tf", ".tfvars":
		return "terraform"
	case ".bicep":
		return "bicep"
	case ".yaml", ".yml", ".json", ".template":
		txt := string(content)
		if strings.Contains(txt, "AWS::") ||
			strings.Contains(txt, "AWSTemplateFormatVersion") ||
			strings.Contains(txt, "Microsoft.") ||
			strings.Contains(txt, "deploymentTemplate") {
			return "iac"
		}
		return ""
	default:
		return ""
	}
}
