package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	// EnvAzureUDKKMSKeyID configures a Cloud KMS MAC key or key version resource name
	// used to deterministically derive Azure Blob User Delegation SAS keys across replicas.
	EnvAzureUDKKMSKeyID = "AZURE_UDK_KMS_KEY_ID"
	// EnvAzureUDKKMSPreviousKeyIDs lists comma-separated previous Cloud KMS MAC key version names
	// accepted during key rotation.
	EnvAzureUDKKMSPreviousKeyIDs = "AZURE_UDK_KMS_PREVIOUS_KEY_IDS"
	// EnvAzureUDKWrappedMasterKey holds a base64-encoded Cloud KMS ciphertext wrapping a
	// cluster-shared Azure UDK master key (>=16 bytes plaintext).
	EnvAzureUDKWrappedMasterKey = "AZURE_UDK_WRAPPED_MASTER_KEY"
	// EnvAzureUDKWrappedPreviousKeys lists comma-separated previous KMS-wrapped master keys
	// accepted during key rotation.
	EnvAzureUDKWrappedPreviousKeys = "AZURE_UDK_WRAPPED_PREVIOUS_KEYS"
	// EnvAzureUDKSecretName configures a Secret Manager secret version resource name holding
	// the cluster-shared Azure UDK master key (raw or base64-encoded, >=16 bytes).
	EnvAzureUDKSecretName = "AZURE_UDK_SECRET_NAME"
	// EnvAzureUDKPreviousSecretNames lists comma-separated previous Secret Manager secret version
	// names accepted during key rotation.
	EnvAzureUDKPreviousSecretNames = "AZURE_UDK_PREVIOUS_SECRET_NAMES"
	// EnvAzureUDKMasterKey holds a base64-encoded cluster-shared Azure UDK master key (>=16 bytes).
	EnvAzureUDKMasterKey = "AZURE_UDK_MASTER_KEY"
	// EnvAzureUDKPreviousKeys lists comma-separated base64-encoded previous Azure UDK master keys
	// accepted during key rotation.
	EnvAzureUDKPreviousKeys = "AZURE_UDK_PREVIOUS_KEYS"

	maxUDKValidity    = 7 * 24 * time.Hour
	defaultSASSkew    = 5 * time.Minute
	maxUDKRequestSize = 64 << 10
)

// ErrNonLoopbackEphemeralUDK is returned when an Azure Blob bridge binds to a non-loopback
// address without configuring a persistent, cluster-shared UDK master key source.
var ErrNonLoopbackEphemeralUDK = errors.New("auth: ephemeral Azure UDK master key refused on non-loopback BRIDGE_LISTEN_ADDR")

// UserDelegationKey is the canonical Azure Blob Storage XML response for
// POST /?restype=service&comp=userdelegationkey.
type UserDelegationKey struct {
	XMLName       xml.Name `xml:"UserDelegationKey"`
	SignedOid     string   `xml:"SignedOid"`
	SignedTid     string   `xml:"SignedTid"`
	SignedStart   string   `xml:"SignedStart"`
	SignedExpiry  string   `xml:"SignedExpiry"`
	SignedService string   `xml:"SignedService"`
	SignedVersion string   `xml:"SignedVersion"`
	Value         string   `xml:"Value"`
}

type keyInfoXML struct {
	XMLName xml.Name `xml:"KeyInfo"`
	Start   string   `xml:"Start"`
	Expiry  string   `xml:"Expiry"`
}

// UDKKeyDeriver deterministically derives 32-byte User-Delegation signing keys
// from cluster-shared key material so any stateless bridge replica verifies
// User-Delegation SAS signatures with zero shared Redis/DB state.
type UDKKeyDeriver interface {
	DeriveUDK(ctx context.Context, k UserDelegationKey) ([]byte, error)
	DeriveCandidateUDKs(ctx context.Context, k UserDelegationKey) ([][]byte, error)
}

// HMACUDKDeriver implements UDKKeyDeriver using a primary and optional previous
// 32-byte master keys for zero-downtime key rotation.
type HMACUDKDeriver struct {
	mu           sync.RWMutex
	closed       bool
	primaryKey   []byte
	previousKeys [][]byte
}

// NewHMACUDKDeriver constructs an HMACUDKDeriver. If primaryKey is nil, a fresh
// random 32-byte key is generated.
func NewHMACUDKDeriver(primaryKey []byte, previousKeys ...[]byte) (*HMACUDKDeriver, error) {
	var pk []byte
	if len(primaryKey) == 0 {
		pk = make([]byte, aes256KeySize)
		if _, err := rand.Read(pk); err != nil {
			return nil, fmt.Errorf("auth: generating UDK master key: %w", err)
		}
	} else {
		if len(primaryKey) < 16 {
			return nil, errors.New("auth: UDK master key must be at least 16 bytes")
		}
		pk = bytes.Clone(primaryKey)
	}
	prev := make([][]byte, 0, len(previousKeys))
	for _, k := range previousKeys {
		if len(k) >= 16 {
			prev = append(prev, bytes.Clone(k))
		}
	}
	return &HMACUDKDeriver{
		primaryKey:   pk,
		previousKeys: prev,
	}, nil
}

// DeriveUDK derives the active 32-byte User-Delegation signing key for k.
func (d *HMACUDKDeriver) DeriveUDK(_ context.Context, k UserDelegationKey) ([]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, ErrSealerClosed
	}
	return hmacSHA256(d.primaryKey, udkDerivationMessage(k)), nil
}

// DeriveCandidateUDKs returns derived keys for the active master key and all
// configured previous master keys so SAS tokens remain valid across rotations.
func (d *HMACUDKDeriver) DeriveCandidateUDKs(_ context.Context, k UserDelegationKey) ([][]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, ErrSealerClosed
	}
	msg := udkDerivationMessage(k)
	out := make([][]byte, 0, 1+len(d.previousKeys))
	out = append(out, hmacSHA256(d.primaryKey, msg))
	for _, prev := range d.previousKeys {
		out = append(out, hmacSHA256(prev, msg))
	}
	return out, nil
}

// Close zeroizes all master keys.
func (d *HMACUDKDeriver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	clear(d.primaryKey)
	for _, k := range d.previousKeys {
		clear(k)
	}
	d.previousKeys = nil
	return nil
}

func udkDerivationMessage(k UserDelegationKey) []byte {
	return []byte("bridgecore:azure-udk:v1\n" +
		k.SignedOid + "\n" +
		k.SignedTid + "\n" +
		k.SignedStart + "\n" +
		k.SignedExpiry + "\n" +
		k.SignedService + "\n" +
		k.SignedVersion)
}

// SASPrincipal holds the verified claims of an Azure User-Delegation or
// Account/Service SAS request.
type SASPrincipal struct {
	SignedOid       string
	SignedTid       string
	Permissions     string
	ResourceType    string
	AccountName     string
	Expiry          time.Time
	IsUserDelegated bool
}

// HasSASPermission reports whether sp contains the required single-char Azure
// SAS permission flag (e.g., 'r', 'w', 'd', 'l', 'c', 'a').
func HasSASPermission(sp string, required byte) bool {
	return strings.IndexByte(sp, required) >= 0
}

// IsUserDelegationSASRequest reports whether r carries Azure User-Delegation SAS query params.
func IsUserDelegationSASRequest(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	q := r.URL.Query()
	return q.Get("sig") != "" && q.Get("skoid") != ""
}

// IsAzureSASRequest reports whether r carries any Azure Storage SAS query params (?sv=...&sig=...).
func IsAzureSASRequest(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	q := r.URL.Query()
	return q.Get("sig") != "" && q.Get("sv") != ""
}

// HandleUserDelegationKey mints a stateless <UserDelegationKey> XML response
// for POST /?restype=service&comp=userdelegationkey.
func HandleUserDelegationKey(w http.ResponseWriter, r *http.Request, deriver UDKKeyDeriver, clock func() time.Time) {
	if deriver == nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeInternal)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusInternalServerError, "InternalError", "UDK key deriver not configured", protocol.AzureHeaderOptions{})
		return
	}
	if clock == nil {
		clock = time.Now
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, maxUDKRequestSize+1))
	if err != nil || len(raw) > maxUDKRequestSize {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Invalid or oversized KeyInfo XML body", protocol.AzureHeaderOptions{})
		return
	}
	var ki keyInfoXML
	if err := xml.Unmarshal(raw, &ki); err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidXmlDocument", "Malformed KeyInfo XML", protocol.AzureHeaderOptions{})
		return
	}
	startT, err := parseAzureSASTime(ki.Start)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidQueryParameterValue", "Invalid KeyInfo Start timestamp", protocol.AzureHeaderOptions{})
		return
	}
	expiryT, err := parseAzureSASTime(ki.Expiry)
	if err != nil || !expiryT.After(startT) || expiryT.Sub(startT) > maxUDKValidity {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidQueryParameterValue", "KeyInfo Expiry must be after Start and within 7 days", protocol.AzureHeaderOptions{})
		return
	}

	version, err := protocol.ResolveAzureVersion(r)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidHeaderValue", err.Error(), protocol.AzureHeaderOptions{})
		return
	}

	oid := "00000000-0000-0000-0000-000000000000"
	tid := "00000000-0000-0000-0000-000000000000"
	if p, ok := PrincipalFromContext(r.Context()); ok {
		if p.ObjectID != "" {
			oid = p.ObjectID
		} else if p.FederatedSubject != "" {
			oid = p.FederatedSubject
		}
		if p.TenantID != "" {
			tid = p.TenantID
		}
	}

	udk := UserDelegationKey{
		SignedOid:     oid,
		SignedTid:     tid,
		SignedStart:   startT.UTC().Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  expiryT.UTC().Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: version,
	}
	keyBytes, err := deriver.DeriveUDK(r.Context(), udk)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeInternal)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusInternalServerError, "InternalError", "Failed to derive user delegation key", protocol.AzureHeaderOptions{})
		return
	}
	defer clear(keyBytes)
	udk.Value = base64.StdEncoding.EncodeToString(keyBytes)

	xmlBytes, err := xml.Marshal(udk)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeInternal)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusInternalServerError, "InternalError", "Failed to marshal UserDelegationKey", protocol.AzureHeaderOptions{})
		return
	}
	full := append([]byte(xml.Header), xmlBytes...)
	if _, _, err := protocol.SetAzureCommonHeaders(w.Header(), r, protocol.AzureHeaderOptions{Version: version}); err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeValidation)
		_ = protocol.WriteAzureXMLError(w, r, http.StatusBadRequest, "InvalidHeaderValue", err.Error(), protocol.AzureHeaderOptions{})
		return
	}
	w.Header().Set("Content-Type", protocol.ContentTypeAzureXML)
	w.Header().Set("Content-Length", strconv.Itoa(len(full)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(full)
}

// VerifyUserDelegationSAS verifies an Azure Blob User-Delegation SAS query
// string (sig, skoid, sktid, skt, ske, sks, skv, sv, sr, se, sp) across all
// Azure SAS string-to-sign versions (<2020-02-10, 2020-02-10..2020-10-02, >=2020-12-06)
// and enforces resource scope boundaries (sr=b vs sr=c).
func VerifyUserDelegationSAS(
	ctx context.Context,
	r *http.Request,
	accountName string,
	deriver UDKKeyDeriver,
	clock func() time.Time,
) (*SASPrincipal, error) {
	return VerifyUserDelegationSASWithTrustedProxies(ctx, r, accountName, deriver, clock, nil)
}

// VerifyUserDelegationSASWithTrustedProxies verifies an Azure Blob User-Delegation SAS
// while honoring X-Forwarded-Proto and X-Forwarded-For only from trustedProxies.
func VerifyUserDelegationSASWithTrustedProxies(
	ctx context.Context,
	r *http.Request,
	accountName string,
	deriver UDKKeyDeriver,
	clock func() time.Time,
	trustedProxies []netip.Prefix,
) (*SASPrincipal, error) {
	if r == nil || r.URL == nil || deriver == nil {
		return nil, ErrInvalidSAS
	}
	if clock == nil {
		clock = time.Now
	}

	q := r.URL.Query()
	sv := q.Get("sv")
	sr := q.Get("sr")
	se := q.Get("se")
	sp := q.Get("sp")
	sigB64 := q.Get("sig")
	skoid := q.Get("skoid")
	sktid := q.Get("sktid")
	skt := q.Get("skt")
	ske := q.Get("ske")
	sks := q.Get("sks")
	skv := q.Get("skv")

	if sv == "" || sr == "" || se == "" || sp == "" || sigB64 == "" ||
		skoid == "" || sktid == "" || skt == "" || ske == "" || sks == "" || skv == "" {
		return nil, ErrInvalidSAS
	}
	if sks != "b" {
		return nil, ErrInvalidSAS
	}
	if strings.ContainsAny(skoid, "\r\n") || strings.ContainsAny(sktid, "\r\n") {
		return nil, ErrInvalidSAS
	}
	if err := protocol.ValidateAzureVersion(sv); err != nil {
		return nil, ErrInvalidSAS
	}
	if err := protocol.ValidateAzureVersion(skv); err != nil {
		return nil, ErrInvalidSAS
	}

	now := clock().UTC()
	sktTime, err := parseAzureSASTime(skt)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	skeTime, err := parseAzureSASTime(ske)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	seTime, err := parseAzureSASTime(se)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	if now.Before(sktTime.Add(-defaultSASSkew)) || now.After(skeTime) {
		return nil, ErrExpiredToken
	}
	if stRaw := q.Get("st"); stRaw != "" {
		stTime, err := parseAzureSASTime(stRaw)
		if err != nil || now.Before(stTime.Add(-defaultSASSkew)) {
			return nil, ErrInvalidSAS
		}
	}
	if now.After(seTime) {
		return nil, ErrExpiredToken
	}
	if err := validateSASIPAndProtocol(r, q, trustedProxies); err != nil {
		return nil, err
	}

	acct, container, blob, pathOK := extractAzureStoragePath(r, accountName)
	if !pathOK || acct == "" || container == "" {
		return nil, ErrInvalidSAS
	}
	// Enforce resource scope: sr=b/bs/bv requires blob path; sr=c allows container or blob inside it.
	if (sr == "b" || sr == "bs" || sr == "bv") && blob == "" {
		return nil, ErrInvalidSAS
	}
	canonResource := "/blob/" + strings.ToLower(acct) + "/" + container
	if sr != "c" && blob != "" {
		canonResource += "/" + blob
	}

	sts := buildUserDelegationSASStringToSign(q, canonResource)
	rawSig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || len(rawSig) != 32 {
		return nil, ErrInvalidSAS
	}

	udk := UserDelegationKey{
		SignedOid:     skoid,
		SignedTid:     sktid,
		SignedStart:   skt,
		SignedExpiry:  ske,
		SignedService: sks,
		SignedVersion: skv,
	}
	candidates, err := deriver.DeriveCandidateUDKs(ctx, udk)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	defer func() {
		for _, k := range candidates {
			clear(k)
		}
	}()
	matched := false
	for _, key := range candidates {
		expected := hmacSHA256(key, []byte(sts))
		if subtle.ConstantTimeCompare(expected, rawSig) == 1 {
			matched = true
			break
		}
	}
	if !matched {
		return nil, ErrInvalidSAS
	}

	return &SASPrincipal{
		SignedOid:       skoid,
		SignedTid:       sktid,
		Permissions:     sp,
		ResourceType:    sr,
		AccountName:     acct,
		Expiry:          seTime,
		IsUserDelegated: true,
	}, nil
}

// VerifyAccountOrServiceSAS verifies an Azure Storage Account SAS (?ss=...&srt=...)
// or Service SAS (?sr=...) signed with the storage account's shared key.
func VerifyAccountOrServiceSAS(
	ctx context.Context,
	r *http.Request,
	accountName string,
	secrets SecretVerifierProvider,
	clock func() time.Time,
) (*SASPrincipal, *HMACKeyRecord, error) {
	return VerifyAccountOrServiceSASWithTrustedProxies(ctx, r, accountName, secrets, clock, nil)
}

// VerifyAccountOrServiceSASWithTrustedProxies verifies an Azure Storage Account or
// Service SAS while honoring X-Forwarded-Proto and X-Forwarded-For only from trustedProxies.
func VerifyAccountOrServiceSASWithTrustedProxies(
	ctx context.Context,
	r *http.Request,
	accountName string,
	secrets SecretVerifierProvider,
	clock func() time.Time,
	trustedProxies []netip.Prefix,
) (*SASPrincipal, *HMACKeyRecord, error) {
	if r == nil || r.URL == nil || secrets == nil {
		return nil, nil, ErrInvalidSAS
	}
	if clock == nil {
		clock = time.Now
	}

	q := r.URL.Query()
	sv := q.Get("sv")
	se := q.Get("se")
	sp := q.Get("sp")
	sigB64 := q.Get("sig")
	if sv == "" || se == "" || sp == "" || sigB64 == "" {
		return nil, nil, ErrInvalidSAS
	}
	if err := protocol.ValidateAzureVersion(sv); err != nil {
		return nil, nil, ErrInvalidSAS
	}

	now := clock().UTC()
	seTime, err := parseAzureSASTime(se)
	if err != nil {
		return nil, nil, ErrInvalidSAS
	}
	if now.After(seTime) {
		return nil, nil, ErrExpiredToken
	}
	if stRaw := q.Get("st"); stRaw != "" {
		stTime, err := parseAzureSASTime(stRaw)
		if err != nil || now.Before(stTime.Add(-defaultSASSkew)) {
			return nil, nil, ErrInvalidSAS
		}
	}
	if err := validateSASIPAndProtocol(r, q, trustedProxies); err != nil {
		return nil, nil, err
	}

	rawSig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || len(rawSig) != 32 {
		return nil, nil, ErrInvalidSAS
	}

	sr := q.Get("sr")
	isAccountSAS := q.Get("ss") != "" && q.Get("srt") != ""

	var (
		acct      string
		sts       string
		canonRes  string
		pathOK    bool
		container string
		blob      string
	)
	if isAccountSAS {
		acct, _, _, pathOK = extractAzureStoragePath(r, accountName)
		if !pathOK || acct == "" {
			return nil, nil, ErrInvalidSAS
		}
		sts = buildAccountSASStringToSign(acct, q)
		if sr == "" {
			sr = q.Get("srt")
		}
	} else {
		hostLower := strings.ToLower(r.Host)
		if hostLower == "" {
			hostLower = strings.ToLower(r.URL.Host)
		}
		pathLower := strings.ToLower(r.URL.Path)
		hasTablePrefix := strings.HasPrefix(pathLower, "/table/")
		hasQueuePrefix := strings.HasPrefix(pathLower, "/queue/")
		isTableSAS := q.Get("tn") != "" || sr == "t" || strings.Contains(hostLower, ".table.") || hasTablePrefix
		isQueueSAS := !isTableSAS && (sr == "q" || strings.Contains(hostLower, ".queue.") || hasQueuePrefix)

		switch {
		case isTableSAS:
			var tableName string
			if hasTablePrefix {
				if hasUnsafeAzureStoragePath(r) {
					return nil, nil, ErrInvalidSAS
				}
				parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 4)
				if len(parts) < 3 || parts[1] == "" || parts[2] == "" {
					return nil, nil, ErrInvalidSAS
				}
				if accountName != "" && !strings.EqualFold(parts[1], accountName) {
					return nil, nil, ErrInvalidSAS
				}
				acct = parts[1]
				tableName = stripODataTableSuffix(parts[2])
			} else {
				acct, container, _, pathOK = extractAzureStoragePath(r, accountName)
				if !pathOK || acct == "" {
					return nil, nil, ErrInvalidSAS
				}
				tableName = stripODataTableSuffix(container)
			}
			if tn := q.Get("tn"); tn != "" {
				if tableName != "" && !strings.EqualFold(tableName, tn) {
					return nil, nil, ErrInvalidSAS
				}
				tableName = tn
			}
			if tableName == "" {
				return nil, nil, ErrInvalidSAS
			}
			canonRes = "/table/" + strings.ToLower(acct) + "/" + strings.ToLower(tableName)
			sts = buildTableSASStringToSign(q, canonRes)
			if sr == "" {
				sr = "t"
			}
		case isQueueSAS:
			var queueName string
			if hasQueuePrefix {
				if hasUnsafeAzureStoragePath(r) {
					return nil, nil, ErrInvalidSAS
				}
				parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 4)
				if len(parts) < 3 || parts[1] == "" || parts[2] == "" {
					return nil, nil, ErrInvalidSAS
				}
				if accountName != "" && !strings.EqualFold(parts[1], accountName) {
					return nil, nil, ErrInvalidSAS
				}
				acct = parts[1]
				queueName = parts[2]
			} else {
				acct, container, _, pathOK = extractAzureStoragePath(r, accountName)
				if !pathOK || acct == "" {
					return nil, nil, ErrInvalidSAS
				}
				queueName = container
			}
			if queueName == "" {
				return nil, nil, ErrInvalidSAS
			}
			canonRes = "/queue/" + strings.ToLower(acct) + "/" + queueName
			sts = buildQueueSASStringToSign(q, canonRes)
			if sr == "" {
				sr = "q"
			}
		default:
			acct, container, blob, pathOK = extractAzureStoragePath(r, accountName)
			if !pathOK || acct == "" || container == "" || sr == "" {
				return nil, nil, ErrInvalidSAS
			}
			if (sr == "b" || sr == "bs" || sr == "bv") && blob == "" {
				return nil, nil, ErrInvalidSAS
			}
			canonRes = "/blob/" + strings.ToLower(acct) + "/" + container
			if sr != "c" && blob != "" {
				canonRes += "/" + blob
			}
			sts = buildServiceSASStringToSign(q, canonRes)
		}
	}

	rec, err := secrets.LookupKey(ctx, acct)
	if err != nil || rec == nil {
		return nil, nil, ErrInvalidSAS
	}
	if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
		return nil, nil, ErrExpiredToken
	}

	expected := hmacSHA256(rec.Secret, []byte(sts))
	if subtle.ConstantTimeCompare(expected, rawSig) != 1 {
		return nil, nil, ErrInvalidSAS
	}
	return &SASPrincipal{
		Permissions:     sp,
		ResourceType:    sr,
		AccountName:     acct,
		Expiry:          seTime,
		IsUserDelegated: false,
	}, rec, nil
}

// SignUserDelegationSAS signs query parameters using a UserDelegationKey's
// Base64 Value and appends sig=... (exported helper for tests).
func SignUserDelegationSAS(udk UserDelegationKey, accountName, container, blob string, params map[string]string) (string, error) {
	keyBytes, err := base64.StdEncoding.DecodeString(udk.Value)
	if err != nil {
		return "", err
	}
	defer clear(keyBytes)
	q := make(map[string][]string, len(params)+6)
	for k, v := range params {
		q[k] = []string{v}
	}
	q["skoid"] = []string{udk.SignedOid}
	q["sktid"] = []string{udk.SignedTid}
	q["skt"] = []string{udk.SignedStart}
	q["ske"] = []string{udk.SignedExpiry}
	q["sks"] = []string{udk.SignedService}
	q["skv"] = []string{udk.SignedVersion}
	if _, ok := q["sv"]; !ok {
		q["sv"] = []string{udk.SignedVersion}
	}

	sr := firstVal(q, "sr")
	canonRes := "/blob/" + strings.ToLower(accountName) + "/" + container
	if sr != "c" && blob != "" {
		canonRes += "/" + blob
	}
	sts := buildUserDelegationSASStringToSign(q, canonRes)
	sig := base64.StdEncoding.EncodeToString(hmacSHA256(keyBytes, []byte(sts)))
	return sig, nil
}

func buildUserDelegationSASStringToSign(q map[string][]string, canonicalizedResource string) string {
	sv := firstVal(q, "sv")
	lines := []string{
		firstVal(q, "sp"),
		firstVal(q, "st"),
		firstVal(q, "se"),
		canonicalizedResource,
		firstVal(q, "skoid"),
		firstVal(q, "sktid"),
		firstVal(q, "skt"),
		firstVal(q, "ske"),
		firstVal(q, "sks"),
		firstVal(q, "skv"),
	}
	if sv >= "2020-02-10" {
		lines = append(lines,
			firstVal(q, "saoid"),
			firstVal(q, "suoid"),
			firstVal(q, "scid"),
		)
	}
	if sv >= "2025-07-05" {
		lines = append(lines,
			firstVal(q, "skdutid"),
			firstVal(q, "sduoid"),
		)
	}
	lines = append(lines,
		firstVal(q, "sip"),
		firstVal(q, "spr"),
		sv,
		firstVal(q, "sr"),
		firstVal(q, "snapshot"),
	)
	if sv >= "2020-12-06" {
		lines = append(lines, firstVal(q, "ses"))
	}
	if sv >= "2026-04-06" {
		lines = append(lines,
			firstVal(q, "srh"),
			firstVal(q, "srq"),
		)
	}
	lines = append(lines,
		firstVal(q, "rscc"),
		firstVal(q, "rscd"),
		firstVal(q, "rsce"),
		firstVal(q, "rscl"),
		firstVal(q, "rsct"),
	)
	return strings.Join(lines, "\n")
}

func buildServiceSASStringToSign(q map[string][]string, canonicalizedResource string) string {
	sv := firstVal(q, "sv")
	lines := []string{
		firstVal(q, "sp"),
		firstVal(q, "st"),
		firstVal(q, "se"),
		canonicalizedResource,
		firstVal(q, "si"),
		firstVal(q, "sip"),
		firstVal(q, "spr"),
		sv,
		firstVal(q, "sr"),
		firstVal(q, "snapshot"),
	}
	if sv >= "2020-12-06" {
		lines = append(lines, firstVal(q, "ses"))
	}
	lines = append(lines,
		firstVal(q, "rscc"),
		firstVal(q, "rscd"),
		firstVal(q, "rsce"),
		firstVal(q, "rscl"),
		firstVal(q, "rsct"),
	)
	return strings.Join(lines, "\n")
}

func buildAccountSASStringToSign(accountName string, q map[string][]string) string {
	sv := firstVal(q, "sv")
	lines := []string{
		strings.ToLower(accountName),
		firstVal(q, "sp"),
		firstVal(q, "ss"),
		firstVal(q, "srt"),
		firstVal(q, "st"),
		firstVal(q, "se"),
		firstVal(q, "sip"),
		firstVal(q, "spr"),
		sv,
	}
	if sv >= "2020-12-06" {
		lines = append(lines, firstVal(q, "ses"))
	}
	lines = append(lines, "") // Trailing newline per Azure Account SAS spec.
	return strings.Join(lines, "\n")
}

func buildQueueSASStringToSign(q map[string][]string, canonicalizedResource string) string {
	lines := []string{
		firstVal(q, "sp"),
		firstVal(q, "st"),
		firstVal(q, "se"),
		canonicalizedResource,
		firstVal(q, "si"),
		firstVal(q, "sip"),
		firstVal(q, "spr"),
		firstVal(q, "sv"),
	}
	return strings.Join(lines, "\n")
}

func buildTableSASStringToSign(q map[string][]string, canonicalizedResource string) string {
	lines := []string{
		firstVal(q, "sp"),
		firstVal(q, "st"),
		firstVal(q, "se"),
		canonicalizedResource,
		firstVal(q, "si"),
		firstVal(q, "sip"),
		firstVal(q, "spr"),
		firstVal(q, "sv"),
		firstVal(q, "spk"),
		firstVal(q, "srk"),
		firstVal(q, "epk"),
		firstVal(q, "erk"),
	}
	return strings.Join(lines, "\n")
}

func stripODataTableSuffix(seg string) string {
	if idx := strings.IndexByte(seg, '('); idx >= 0 {
		return seg[:idx]
	}
	return seg
}

func validateSASIPAndProtocol(r *http.Request, q url.Values, trustedProxies []netip.Prefix) error {
	if spr := strings.TrimSpace(q.Get("spr")); spr != "" {
		isHTTPS := IsHTTPSRequest(r, trustedProxies)
		switch strings.ToLower(spr) {
		case "https":
			if !isHTTPS {
				return ErrInvalidSAS
			}
		case "https,http", "http,https":
		default:
			return ErrInvalidSAS
		}
	}
	if sip := strings.TrimSpace(q.Get("sip")); sip != "" {
		clientIP := ExtractClientIP(r, trustedProxies)
		if clientIP == nil || !ipMatchesSASRange(clientIP, sip) {
			return ErrInvalidSAS
		}
	}
	return nil
}

func ipMatchesSASRange(clientIP net.IP, sip string) bool {
	c4 := clientIP.To4()
	var clientBytes []byte
	if c4 != nil {
		clientBytes = c4
	} else {
		c16 := clientIP.To16()
		if c16 == nil {
			return false
		}
		clientBytes = c16
	}
	for _, item := range strings.Split(sip, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if startStr, endStr, isRange := strings.Cut(item, "-"); isRange {
			startIP := net.ParseIP(strings.TrimSpace(startStr))
			endIP := net.ParseIP(strings.TrimSpace(endStr))
			if startIP == nil || endIP == nil {
				return false
			}
			var sBytes, eBytes []byte
			if c4 != nil {
				sBytes = startIP.To4()
				eBytes = endIP.To4()
			} else {
				if startIP.To4() != nil || endIP.To4() != nil {
					continue
				}
				sBytes = startIP.To16()
				eBytes = endIP.To16()
			}
			if sBytes == nil || eBytes == nil {
				continue
			}
			if bytes.Compare(clientBytes, sBytes) >= 0 && bytes.Compare(clientBytes, eBytes) <= 0 {
				return true
			}
		} else {
			allowedIP := net.ParseIP(item)
			if allowedIP != nil && clientIP.Equal(allowedIP) {
				return true
			}
		}
	}
	return false
}

func firstVal(m map[string][]string, k string) string {
	if vs := m[k]; len(vs) > 0 {
		return vs[0]
	}
	return ""
}

const maxAzurePathUnescapePasses = 8

func hasUnsafeAzureStoragePath(r *http.Request) bool {
	return hasUnsafeAzureStoragePathWithBlobPrefix(r, -1)
}

// hasUnsafeAzureStoragePathWithBlobPrefix validates both r.URL.Path and
// r.URL.RawPath for traversal, obfuscation, and encoded-slash smuggling.
// r.URL.Path is always validated strictly. On r.URL.RawPath, when
// blobPrefixSegs >= 0, single-encoded '%2F'/'%2f' in segments at index
// >= blobPrefixSegs (the Azure blob path portion after account/container) is
// normalized to '/' before traversal/segment validation, matching
// azure-sdk-for-go's url.PathEscape encoding of blob names while continuing to
// reject '%2F' in account/container/table/queue segments, double-encoded
// '%252F', '.', '..', '\', and NUL.
func hasUnsafeAzureStoragePathWithBlobPrefix(r *http.Request, blobPrefixSegs int) bool {
	if r == nil || r.URL == nil {
		return true
	}
	if r.URL.Path != "" && hasUnsafeEncodedAzurePath(r.URL.Path) {
		return true
	}
	if r.URL.RawPath != "" {
		rawToCheck := r.URL.RawPath
		if blobPrefixSegs >= 0 {
			rawToCheck = normalizeSingleEncodedBlobSlashes(rawToCheck, blobPrefixSegs)
		}
		if hasUnsafeEncodedAzurePath(rawToCheck) {
			return true
		}
	}
	return false
}

func normalizeSingleEncodedBlobSlashes(rawPath string, blobPrefixSegs int) string {
	if blobPrefixSegs < 0 || rawPath == "" || strings.HasPrefix(rawPath, "//") {
		return rawPath
	}
	hasLeadingSlash := strings.HasPrefix(rawPath, "/")
	trimmed := strings.TrimPrefix(rawPath, "/")
	segs := strings.Split(trimmed, "/")
	if len(segs) <= blobPrefixSegs {
		return rawPath
	}
	for i := blobPrefixSegs; i < len(segs); i++ {
		segs[i] = strings.ReplaceAll(segs[i], "%2F", "/")
		segs[i] = strings.ReplaceAll(segs[i], "%2f", "/")
	}
	joined := strings.Join(segs, "/")
	if hasLeadingSlash {
		return "/" + joined
	}
	return joined
}

// hasUnsafeEncodedAzurePath iteratively percent-unescapes raw up to
// maxAzurePathUnescapePasses until fixed-point convergence, checking both whole
// paths and individual '/' segments at every layer. It fails closed on any
// traversal segment ('.', '..'), backslash, NUL byte, encoded slash inside a
// segment, malformed '%' escape, or non-converging nested encoding bomb.
func hasUnsafeEncodedAzurePath(raw string) bool {
	cur := raw
	for pass := 0; pass <= maxAzurePathUnescapePasses; pass++ {
		if checkUnsafePathSegments(cur) {
			return true
		}
		for _, seg := range strings.Split(cur, "/") {
			if hasUnsafeEncodedSegment(seg) {
				return true
			}
		}
		next, err := url.PathUnescape(cur)
		if err != nil {
			return true
		}
		if next == cur {
			return false
		}
		cur = next
	}
	// Did not converge within the bounded unescape cap (obfuscation bomb).
	return true
}

func hasUnsafeEncodedSegment(seg string) bool {
	cur := seg
	for pass := 0; pass <= maxAzurePathUnescapePasses; pass++ {
		if cur == "." || cur == ".." || strings.ContainsAny(cur, "/\\\x00") {
			return true
		}
		if pass > 0 && checkUnsafePathSegments(cur) {
			return true
		}
		next, err := url.PathUnescape(cur)
		if err != nil {
			return true
		}
		if next == cur {
			return false
		}
		cur = next
	}
	return true
}

func checkUnsafePathSegments(p string) bool {
	if strings.ContainsAny(p, "\\\x00") {
		return true
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

func extractAzureStoragePath(r *http.Request, defaultAccount string) (account, container, blob string, ok bool) {
	if r == nil || r.URL == nil {
		return "", "", "", false
	}
	acct := strings.TrimSpace(defaultAccount)
	host := r.Host
	if host == "" && r.URL != nil {
		host = r.URL.Host
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else {
		host = strings.Trim(host, "[]")
	}
	if acct == "" && net.ParseIP(host) == nil && strings.Contains(strings.ToLower(host), ".blob.") {
		if prefix, _, ok := strings.Cut(host, "."); ok && prefix != "" {
			acct = prefix
		}
	}

	p := strings.TrimPrefix(r.URL.Path, "/")
	blobPrefixSegs := -1
	if p != "" {
		parts := strings.SplitN(p, "/", 2)
		if acct == "" || strings.EqualFold(parts[0], acct) {
			// Path-style Azurite/localhost URL: /<account>/<container>/<blob>
			blobPrefixSegs = 2
		} else {
			// Virtual-hosted URL: /<container>/<blob>
			blobPrefixSegs = 1
		}
	}
	if hasUnsafeAzureStoragePathWithBlobPrefix(r, blobPrefixSegs) {
		return "", "", "", false
	}

	if p == "" {
		return acct, "", "", true
	}
	parts := strings.SplitN(p, "/", 2)
	if acct == "" || strings.EqualFold(parts[0], acct) {
		// Path-style Azurite/localhost URL: /<account>/<container>/<blob>
		acct = parts[0]
		if len(parts) < 2 {
			return acct, "", "", true
		}
		rest := strings.SplitN(parts[1], "/", 2)
		if len(rest) == 1 {
			return acct, rest[0], "", true
		}
		return acct, rest[0], rest[1], true
	}
	if len(parts) == 1 {
		return acct, parts[0], "", true
	}
	return acct, parts[0], parts[1], true
}

func parseAzureSASTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04Z",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid Azure timestamp %q", s)
}
