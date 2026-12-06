package secretskms

import (
	"bytes"
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// AWS KMS
// ---------------------------------------------------------------------------

func (b *Backend) CreateKMSKey(ctx context.Context, keySpec, keyUsage, desc string) (*kmsKeyRecord, error) {
	if keySpec == "" {
		keySpec = "SYMMETRIC_DEFAULT"
	}
	if keyUsage == "" {
		if strings.HasPrefix(keySpec, "SYMMETRIC") {
			keyUsage = "ENCRYPT_DECRYPT"
		} else {
			keyUsage = "SIGN_VERIFY"
		}
	}
	keyID := uuid.NewString()
	loc := "global"
	if b.liveGCP && b.region != "" {
		loc = b.region
	}
	resName := fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/cryptoKeys/%s", b.projectID, loc, defaultKeyRing, keyID)
	rec := &kmsKeyRecord{
		KeyID:       keyID,
		ARN:         fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", keyID),
		Resource:    resName,
		KeySpec:     keySpec,
		KeyUsage:    keyUsage,
		Enabled:     true,
		Description: desc,
	}

	if b.liveGCP {
		purpose := "ENCRYPT_DECRYPT"
		alg := "GOOGLE_SYMMETRIC_ENCRYPTION"
		if keyUsage == "SIGN_VERIFY" {
			purpose = "ASYMMETRIC_SIGN"
			alg = "EC_SIGN_P256_SHA256"
			if strings.HasPrefix(keySpec, "RSA") {
				alg = "RSA_SIGN_PSS_2048_SHA256"
			}
		}
		if err := b.liveGCPCreateKMSKey(ctx, resName, purpose, alg); err != nil {
			return nil, err
		}
		if keyUsage == "SIGN_VERIFY" {
			pemStr, err := b.liveGCPGetKMSPublicKey(ctx, resName)
			if err != nil {
				return nil, err
			}
			rec.PublicPEM = pemStr
		}
	} else if b.mockGCPEndpoint != "" {
		purpose := "ENCRYPT_DECRYPT"
		alg := "GOOGLE_SYMMETRIC_ENCRYPTION"
		if keyUsage == "SIGN_VERIFY" {
			purpose = "ASYMMETRIC_SIGN"
			alg = "EC_SIGN_P256_SHA256"
			if strings.HasPrefix(keySpec, "RSA") {
				alg = "RSA_SIGN_PSS_2048_SHA256"
			}
		}
		_ = b.mockGCPCreateKMSKey(ctx, resName, purpose, alg)
		if keyUsage == "SIGN_VERIFY" {
			if pemStr, err := b.mockGCPGetKMSPublicKey(ctx, resName); err == nil {
				rec.PublicPEM = pemStr
			}
		}
	} else {
		if keyUsage == "ENCRYPT_DECRYPT" {
			aesKey := make([]byte, 32)
			_, _ = rand.Read(aesKey)
			rec.LocalAES = aesKey
		} else {
			ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			rec.LocalEC = ecKey
			der, _ := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
			rec.PublicPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
		}
	}

	b.mu.Lock()
	b.kmsKeys[keyID] = rec
	b.mu.Unlock()
	return rec, nil
}

func (b *Backend) CreateKMSAlias(aliasName, keyID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !strings.HasPrefix(aliasName, "alias/") {
		aliasName = "alias/" + aliasName
	}
	b.kmsAliases[aliasName] = keyID
}

func (b *Backend) resolveKMSLocked(idOrARN string) (*kmsKeyRecord, bool) {
	s := strings.TrimSpace(idOrARN)
	if strings.HasPrefix(s, "arn:aws:kms:") {
		if idx := strings.LastIndex(s, ":key/"); idx >= 0 {
			s = s[idx+len(":key/"):]
		} else if idx := strings.LastIndex(s, ":alias/"); idx >= 0 {
			s = "alias/" + s[idx+len(":alias/"):]
		}
	}
	if targetID, ok := b.kmsAliases[s]; ok {
		s = targetID
	}
	if rec, ok := b.kmsKeys[s]; ok {
		return rec, true
	}
	for _, rec := range b.kmsKeys {
		if rec.Resource == s {
			return rec, true
		}
	}
	if b.liveGCP && strings.HasPrefix(s, "projects/") && strings.Contains(s, "/cryptoKeys/") {
		_, shortID, _ := strings.Cut(s, "/cryptoKeys/")
		return &kmsKeyRecord{
			KeyID:    shortID,
			ARN:      fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", shortID),
			Resource: s,
			KeySpec:  "SYMMETRIC_DEFAULT",
			KeyUsage: "ENCRYPT_DECRYPT",
			Enabled:  true,
		}, true
	}
	return nil, false
}

func (b *Backend) DescribeKMSKey(keyID string) (*kmsKeyRecord, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return nil, errNotFound
	}
	cp := *rec
	return &cp, nil
}

func (b *Backend) SetKMSKeyEnabled(keyID string, enabled bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return errNotFound
	}
	rec.Enabled = enabled
	return nil
}

func (b *Backend) ScheduleKMSKeyDeletion(keyID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return errNotFound
	}
	rec.PendingDel = true
	rec.Enabled = false
	rec.DeletionAt = time.Now().Add(7 * 24 * time.Hour).Unix()
	return nil
}

func (b *Backend) KMSEncrypt(ctx context.Context, keyID string, plaintext []byte, encCtx map[string]string) (arn string, wrappedB64 string, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", "", errNotFound
	}
	if rec.PendingDel {
		return "", "", errInvalidKeyState
	}
	if !rec.Enabled {
		return "", "", errDisabledKey
	}
	if rec.KeyUsage != "ENCRYPT_DECRYPT" {
		return "", "", errInvalidKeyUsage
	}
	aad, err := CanonicalJCS(encCtx)
	if err != nil {
		return "", "", errInvalidRequest
	}

	var rawCT []byte
	if b.liveGCP {
		rawCT, err = b.liveGCPKMSEncrypt(ctx, rec.Resource, plaintext, aad)
		if err != nil {
			return "", "", err
		}
	} else if b.mockGCPEndpoint != "" {
		rawCT, err = b.mockGCPKMSEncrypt(ctx, rec.Resource, plaintext, aad)
		if err != nil {
			return "", "", err
		}
	} else {
		if len(rec.LocalAES) == 0 {
			return "", "", errInvalidKeyUsage
		}
		block, err := aes.NewCipher(rec.LocalAES)
		if err != nil {
			return "", "", errInvalidRequest
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return "", "", errInvalidRequest
		}
		nonce := make([]byte, gcm.NonceSize())
		_, _ = rand.Read(nonce)
		rawCT = gcm.Seal(nonce, nonce, plaintext, aad)
	}

	env := WrapGKMS(rec.KeyID, rawCT)
	return rec.ARN, base64.StdEncoding.EncodeToString(env), nil
}

func (b *Backend) KMSDecrypt(ctx context.Context, keyIDHint string, ctBytes []byte, encCtx map[string]string) (arn, keyID string, plaintext []byte, err error) {
	var rawCT []byte
	var rec kmsKeyRecord
	var ok bool

	if bytes.HasPrefix(ctBytes, gkmsMagic) {
		embeddedKeyID, unwrappedCT, uerr := UnwrapGKMS(ctBytes)
		if uerr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		rawCT = unwrappedCT
		b.mu.RLock()
		embRec, embOK := b.resolveKMSLocked(embeddedKeyID)
		if keyIDHint != "" {
			hintRec, hintOK := b.resolveKMSLocked(keyIDHint)
			if !hintOK {
				b.mu.RUnlock()
				if embOK {
					return "", "", nil, errIncorrectKey
				}
				return "", "", nil, errNotFound
			}
			if (embOK && hintRec.KeyID != embRec.KeyID) || (!embOK && hintRec.KeyID != embeddedKeyID) {
				b.mu.RUnlock()
				return "", "", nil, errIncorrectKey
			}
			rec = *hintRec
			ok = true
		} else if embOK {
			rec = *embRec
			ok = true
		}
		b.mu.RUnlock()
		if !ok {
			return "", "", nil, errInvalidCiphertext
		}
	} else {
		if keyIDHint == "" {
			return "", "", nil, errInvalidCiphertext
		}
		rawCT = ctBytes
		b.mu.RLock()
		hintRec, hintOK := b.resolveKMSLocked(keyIDHint)
		if hintOK {
			rec = *hintRec
			ok = true
		}
		b.mu.RUnlock()
		if !ok {
			return "", "", nil, errNotFound
		}
	}

	if rec.PendingDel {
		return "", "", nil, errInvalidKeyState
	}
	if !rec.Enabled {
		return "", "", nil, errDisabledKey
	}
	if rec.KeyUsage != "ENCRYPT_DECRYPT" {
		return "", "", nil, errInvalidKeyUsage
	}

	aad, err := CanonicalJCS(encCtx)
	if err != nil {
		return "", "", nil, errInvalidCiphertext
	}
	if b.liveGCP {
		pt, derr := b.liveGCPKMSDecrypt(ctx, rec.Resource, rawCT, aad)
		if derr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		return rec.ARN, rec.KeyID, pt, nil
	}
	if b.mockGCPEndpoint != "" {
		pt, derr := b.mockGCPKMSDecrypt(ctx, rec.Resource, rawCT, aad)
		if derr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		return rec.ARN, rec.KeyID, pt, nil
	}
	if len(rec.LocalAES) == 0 {
		return "", "", nil, errInvalidKeyUsage
	}
	block, err := aes.NewCipher(rec.LocalAES)
	if err != nil {
		return "", "", nil, errInvalidRequest
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", "", nil, errInvalidRequest
	}
	if len(rawCT) < gcm.NonceSize()+gcm.Overhead() {
		return "", "", nil, errInvalidCiphertext
	}
	pt, oerr := gcm.Open(nil, rawCT[:gcm.NonceSize()], rawCT[gcm.NonceSize():], aad)
	if oerr != nil {
		return "", "", nil, errInvalidCiphertext
	}
	return rec.ARN, rec.KeyID, pt, nil
}

func (b *Backend) KMSSign(ctx context.Context, keyID string, msg []byte, msgType, alg string) (arn string, sig []byte, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", nil, errNotFound
	}
	digest, hashFunc := computeKMSDigest(msg, msgType, alg)
	_ = hashFunc
	if b.liveGCP {
		s, serr := b.liveGCPKMSSign(ctx, rec.Resource, digest, alg)
		return rec.ARN, s, serr
	}
	if b.mockGCPEndpoint != "" {
		s, serr := b.mockGCPKMSSign(ctx, rec.Resource, digest, alg)
		return rec.ARN, s, serr
	}
	if rec.LocalEC == nil {
		return "", nil, errInvalidRequest
	}
	s, serr := ecdsa.SignASN1(rand.Reader, rec.LocalEC, digest)
	return rec.ARN, s, serr
}

func (b *Backend) KMSVerify(ctx context.Context, keyID string, msg []byte, msgType, alg string, sig []byte) (arn string, valid bool, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", false, errNotFound
	}
	pemStr := rec.PublicPEM
	if pemStr == "" && b.liveGCP {
		pemStr, err = b.liveGCPGetKMSPublicKey(ctx, rec.Resource)
		if err != nil {
			return "", false, err
		}
		b.mu.Lock()
		if cur, exists := b.kmsKeys[rec.KeyID]; exists {
			cur.PublicPEM = pemStr
		}
		b.mu.Unlock()
	} else if pemStr == "" && b.mockGCPEndpoint != "" {
		pemStr, err = b.mockGCPGetKMSPublicKey(ctx, rec.Resource)
		if err != nil {
			return "", false, err
		}
		b.mu.Lock()
		if cur, exists := b.kmsKeys[rec.KeyID]; exists {
			cur.PublicPEM = pemStr
		}
		b.mu.Unlock()
	}
	blk, _ := pem.Decode([]byte(pemStr))
	if blk == nil {
		return "", false, errInvalidSignature
	}
	pub, perr := x509.ParsePKIXPublicKey(blk.Bytes)
	if perr != nil {
		return "", false, errInvalidSignature
	}
	digest, hashFunc := computeKMSDigest(msg, msgType, alg)
	switch pk := pub.(type) {
	case *ecdsa.PublicKey:
		if !ecdsa.VerifyASN1(pk, digest, sig) {
			return rec.ARN, false, errInvalidSignature
		}
		return rec.ARN, true, nil
	case *rsa.PublicKey:
		if strings.Contains(alg, "PSS") {
			if err := rsa.VerifyPSS(pk, hashFunc, digest, sig, nil); err != nil {
				return rec.ARN, false, errInvalidSignature
			}
			return rec.ARN, true, nil
		}
		if err := rsa.VerifyPKCS1v15(pk, hashFunc, digest, sig); err != nil {
			return rec.ARN, false, errInvalidSignature
		}
		return rec.ARN, true, nil
	default:
		return "", false, errInvalidSignature
	}
}

func computeKMSDigest(msg []byte, msgType, alg string) ([]byte, crypto.Hash) {
	hType := crypto.SHA256
	if strings.Contains(alg, "384") {
		hType = crypto.SHA384
	} else if strings.Contains(alg, "512") {
		hType = crypto.SHA512
	}
	if strings.EqualFold(msgType, "DIGEST") {
		return msg, hType
	}
	switch hType {
	case crypto.SHA384:
		s := sha512.Sum384(msg)
		return s[:], hType
	case crypto.SHA512:
		s := sha512.Sum512(msg)
		return s[:], hType
	default:
		s := sha256.Sum256(msg)
		return s[:], hType
	}
}
