package handlers

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash/crc32"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const maxRequestBodyBytes = 4 << 20 // 4 MiB

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

func readLimitedBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	return io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
}

func decodeJSONBody(r *http.Request, dst any) error {
	raw, err := readLimitedBody(r)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeGoogleError(w http.ResponseWriter, httpStatus int, rpcStatus, message string) {
	writeJSON(w, httpStatus, map[string]any{
		"error": map[string]any{
			"code":    httpStatus,
			"message": message,
			"status":  rpcStatus,
		},
	})
}

func writeOAuthError(w http.ResponseWriter, httpStatus int, errCode, desc string) {
	writeJSON(w, httpStatus, map[string]any{
		"error":             errCode,
		"error_description": desc,
	})
}

func crc32cString(data []byte) string {
	return strconv.FormatUint(uint64(crc32.Checksum(data, crc32cTable)), 10)
}

func shortSHA256Hex(input string, n int) string {
	sum := sha256.Sum256([]byte(input))
	h := hex.EncodeToString(sum[:])
	if n > 0 && n < len(h) {
		return h[:n]
	}
	return h
}

// splitResourceAction splits ".../resource:action" into (".../resource", "action").
func splitResourceAction(p string) (string, string) {
	lastSlash := strings.LastIndex(p, "/")
	lastColon := strings.LastIndex(p, ":")
	if lastColon > lastSlash && lastColon >= 0 {
		return p[:lastColon], p[lastColon+1:]
	}
	return p, ""
}
