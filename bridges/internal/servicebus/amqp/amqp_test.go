package amqp_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func makeTestAMQPJWT(t *testing.T, subject string) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{
		"alg": "HS256",
		"typ": "JWT",
		"kid": "e2e-test-key",
	})
	now := time.Now().Unix()
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":   "https://issuer.e2e.local",
		"sub":   subject,
		"email": subject,
		"aud":   "gcp-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	h := base64.RawURLEncoding.EncodeToString(hdrJSON)
	p := base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte("e2e-test-hmac-secret"))
	_, _ = mac.Write([]byte(h + "." + p))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return h + "." + p + "." + sig
}

func makeTestSASToken(resourceURI, keyName string, secret []byte, expiry time.Time) string {
	se := strconv.FormatInt(expiry.Unix(), 10)
	sr := url.QueryEscape(resourceURI)
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(sr + "\n" + se))
	sig := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return fmt.Sprintf("SharedAccessSignature sr=%s&sig=%s&se=%s&skn=%s", sr, sig, se, url.QueryEscape(keyName))
}

func TestAMQPValueEncodeDecodeRoundTrip(t *testing.T) {
	vals := []any{
		nil,
		true,
		false,
		amqp.UByte(1),
		amqp.UShort(512),
		amqp.UInt(65536),
		amqp.ULong(123456789012),
		int32(-42),
		int64(-9999999999),
		"hello-amqp",
		amqp.Symbol("amqp:accepted:list"),
		[]byte{0xde, 0xad, 0xbe, 0xef},
		[]any{"a", int64(2), true},
		map[string]any{"k": "v", "n": int64(7)},
		amqp.Described{Descriptor: uint64(0x28), Value: []any{"orders"}},
	}

	for i, v := range vals {
		buf, err := amqp.EncodeFrame(amqp.DescOpen, []any{v}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			t.Fatalf("case %d encode: %v", i, err)
		}
		if len(buf) < 8 {
			t.Fatalf("case %d short frame", i)
		}
		size := binary.BigEndian.Uint32(buf[:4])
		if int(size) != len(buf) {
			t.Fatalf("case %d size=%d len=%d", i, size, len(buf))
		}
		frame := &protocol.AMQPFrame{
			Type:    buf[5],
			Channel: binary.BigEndian.Uint16(buf[6:8]),
			Payload: buf[8:],
		}
		desc, fields, _, err := amqp.DecodePerformative(frame)
		if err != nil {
			t.Fatalf("case %d decode: %v", i, err)
		}
		if desc != amqp.DescOpen || len(fields) != 1 {
			t.Fatalf("case %d unexpected desc=%x fields=%v", i, desc, fields)
		}
	}
}

func FuzzAMQPDecode(f *testing.F) {
	seed1, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"c1", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	seed2, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"m1"}},
		{Descriptor: amqp.DescData, Value: []byte("hello")},
	})
	f.Add(seed1)
	f.Add(seed2)
	f.Add([]byte{0x00, 0x53, 0x75, 0xa0, 0x03, 'a', 'b', 'c'})

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = amqp.DecodeValue(data, 0)
		_, _ = amqp.DecodeMessageSections(data)
		if len(data) > 0 {
			_, _, _, _ = amqp.DecodePerformative(&protocol.AMQPFrame{Payload: data})
		}
	})
}

func TestAMQPPeekLockMixedEndianGuidAndBatchAndCBS(t *testing.T) {
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "e2e-test-hmac-secret")

	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"gcp-migration-bridges"},
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer jwks.Close()

	cfg := servicebus.Config{
		BridgeName:           "azure-servicebus-queues",
		GCPProjectID:         "test-proj",
		GCPRegion:            "us-central1",
		StorageAccountName:   "devstoreaccount1",
		AuthMode:             auth.AuthModeFederatedPrincipal,
		MaxSBMessageBytes:    1 << 20,
		MaxQueueMessageBytes: 65536,
		JWKSVerifier:         jwks,
		SeedQueues: []servicebus.QueueSeed{
			{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10},
		},
	}
	backend, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatalf("NewMemoryDriver: %v", err)
	}
	defer backend.Close()

	svc, err := servicebus.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer srv.Close()

	cConn, sConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.ServeConn(ctx, sConn)
	}()
	defer func() {
		_ = cConn.Close()
		wg.Wait()
	}()

	// 1. Negotiate AMQP 1.0 bare header
	if _, err := cConn.Write(protocol.AMQPHeaderBare[:]); err != nil {
		t.Fatal(err)
	}
	gotHdr, err := protocol.ReadAMQPProtocolHeader(cConn)
	if err != nil || gotHdr != protocol.AMQPHeaderBare {
		t.Fatalf("header = %v err=%v", gotHdr, err)
	}

	// 2. Open + Begin
	openBytes, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"test-client", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(openBytes)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}
	beginBytes, _ := amqp.EncodeFrame(amqp.DescBegin, []any{nil, amqp.UInt(0), amqp.UInt(100), amqp.UInt(100)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(beginBytes)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}

	// 3. Attach $cbs sender & reply receiver -> test bad.jwt.sig -> 401
	cbsTxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsTxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	cbsRxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsRxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	badCBSBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-1", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": "put-token",
			"type":      "jwt",
			"name":      "orders",
		}},
		{Descriptor: amqp.DescAmqpValue, Value: "bad.jwt.sig"},
	})
	cbsXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false}, 0, badCBSBody, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsXfer)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disposition
	cbsRespFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, cbsRespPayload, err := amqp.DecodePerformative(cbsRespFrame)
	if err != nil {
		t.Fatal(err)
	}
	cbsSecs, err := amqp.DecodeMessageSections(cbsRespPayload)
	if err != nil {
		t.Fatal(err)
	}
	cbsApp, _ := cbsSecs[amqp.DescApplicationProperties].(map[string]any)
	if code, ok := cbsApp["status-code"]; !ok || (code != int32(401) && code != int64(401)) {
		t.Fatalf("expected $cbs status-code 401 for bad.jwt.sig, got %v", cbsApp)
	}

	// 3b. Attempting to attach "orders" after 401 MUST be rejected with amqp:unauthorized-access
	unauthAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-unauth", amqp.UInt(99), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(unauthAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	unauthDet, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	uDesc, uFields, _, _ := amqp.DecodePerformative(unauthDet)
	if uDesc != amqp.DescDetach {
		t.Fatalf("expected DETACH after unauth attach, got 0x%x", uDesc)
	}
	if !strings.Contains(fmt.Sprint(uFields), errmap.AMQPConditionUnauthorizedAccess) {
		t.Fatalf("expected %s in detach fields, got %v", errmap.AMQPConditionUnauthorizedAccess, uFields)
	}

	// 3c. Authenticate via $cbs put-token with valid JWT -> 202 Accepted
	goodCBSBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-2", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": "put-token",
			"type":      "jwt",
			"name":      "orders",
		}},
		{Descriptor: amqp.DescAmqpValue, Value: makeTestAMQPJWT(t, "alice@contoso.com")},
	})
	goodXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(1), []byte{9}, amqp.UInt(0), false}, 0, goodCBSBody, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(goodXfer)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disposition
	goodRespFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, goodPayload, _ := amqp.DecodePerformative(goodRespFrame)
	goodSecs, _ := amqp.DecodeMessageSections(goodPayload)
	goodApp, _ := goodSecs[amqp.DescApplicationProperties].(map[string]any)
	if code, ok := goodApp["status-code"]; !ok || (code != int32(202) && code != int64(202)) {
		t.Fatalf("expected $cbs status-code 202 for valid JWT, got %v", goodApp)
	}

	// 4. Attach sender to "orders" and send 0x80013700 batch of 2 messages
	sndAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-orders", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(sndAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	inner1, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"batch-m1"}},
		{Descriptor: amqp.DescData, Value: []byte("hello-1")},
	})
	inner2, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"batch-m2"}},
		{Descriptor: amqp.DescData, Value: []byte("hello-2")},
	})
	batchBytes, err := protocol.EncodeAMQPBatch([][]byte{inner1, inner2})
	if err != nil {
		t.Fatal(err)
	}
	batchXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(2), amqp.UInt(1), []byte{2}, amqp.UInt(protocol.AMQPBatchMessageFormat), false,
	}, 0, batchBytes, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(batchXfer)
	dispFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	dDesc, dFields, _, _ := amqp.DecodePerformative(dispFrame)
	if dDesc != amqp.DescDisposition || len(dFields) < 5 {
		t.Fatalf("expected batch disposition, got %x %v", dDesc, dFields)
	}

	// 5. Attach PeekLock receiver to "orders" & flow credit=1 -> verify 16-byte .NET Guid delivery-tag
	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-orders", amqp.UInt(3), true, amqp.UByte(0), amqp.UByte(1),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(rxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	flowBytes, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(3), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(flowBytes)

	xferFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	xDesc, xFields, _, err := amqp.DecodePerformative(xferFrame)
	if err != nil || xDesc != amqp.DescTransfer {
		t.Fatalf("expected TRANSFER, got %x err=%v", xDesc, err)
	}
	tagBytes, ok := xFields[2].([]byte)
	if !ok || len(tagBytes) != 16 {
		t.Fatalf("expected 16-byte delivery-tag, got %T %v", xFields[2], xFields[2])
	}
	var dn [16]byte
	copy(dn[:], tagBytes)
	leUUID := protocol.FormatDotNetGUID(dn)
	beUUID := uuid.UUID(dn).String()
	if strings.EqualFold(leUUID, beUUID) {
		t.Fatalf("expected mixed-endian GUID %s to differ from big-endian %s", leUUID, beUUID)
	}

	// Big-endian UUID must fail Complete with 410 Gone; mixed-endian .NET Guid must succeed!
	if err := svc.CompleteMessage(context.Background(), beUUID, 0); err == nil {
		t.Fatalf("expected big-endian UUID %s to be rejected", beUUID)
	} else if !errors.Is(err, servicebus.ErrMessageLockLost) {
		t.Fatalf("expected ErrMessageLockLost, got %v", err)
	}
	if err := svc.CompleteMessage(context.Background(), leUUID, 0); err != nil {
		t.Fatalf("expected mixed-endian .NET Guid %s to settle cleanly, got %v", leUUID, err)
	}
}

func TestAMQPWSB10UpgradeThroughBridgecorePipeline(t *testing.T) {
	cfg := servicebus.Config{
		BridgeName:           "azure-servicebus-queues",
		GCPProjectID:         "test-proj",
		GCPRegion:            "us-central1",
		StorageAccountName:   "devstoreaccount1",
		AuthMode:             auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:    1 << 20,
		MaxQueueMessageBytes: 65536,
	}
	backend, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	svc, err := servicebus.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())

	amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer amqpSrv.Close()
	router := servicebus.NewRouter(svc, amqpSrv)

	authMw, err := auth.NewAuthenticator(auth.AuthenticatorConfig{Mode: auth.AuthModeWorkloadPassthrough})
	if err != nil {
		t.Fatal(err)
	}
	emitter, err := audit.NewEmitter(audit.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-servicebus-queues",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		},
		Authenticator:        authMw,
		AuditEmitter:         emitter,
		OperationClassifier:  router.OperationClassifier,
		AuditTargetExtractor: router.AuditTargetExtractor,
		ErrorHandler:         router.HandleError,
	})
	if err != nil {
		t.Fatal(err)
	}

	ts := httptest.NewServer(pipeline)
	defer ts.Close()

	addr := strings.TrimPrefix(ts.URL, "http://")
	rawConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()

	reqStr := "GET /$servicebus/websocket HTTP/1.1\r\n" +
		"Host: " + addr + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Protocol: AMQPWSB10\r\n\r\n"
	if _, err := rawConn.Write([]byte(reqStr)); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 4096)
	n, err := rawConn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	respHead := string(buf[:n])
	if !strings.Contains(respHead, "101 Switching Protocols") || !strings.Contains(respHead, "AMQPWSB10") {
		t.Fatalf("unexpected WS upgrade response: %q", respHead)
	}

	// Send masked binary WS frame containing AMQP\x00\x01\x00\x00
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}
	wsFrame := []byte{0x82, 0x88, mask[0], mask[1], mask[2], mask[3]}
	for i, b := range protocol.AMQPHeaderBare {
		wsFrame = append(wsFrame, b^mask[i&3])
	}
	if _, err := rawConn.Write(wsFrame); err != nil {
		t.Fatal(err)
	}

	wsResp := make([]byte, 10)
	if _, err := io.ReadFull(rawConn, wsResp); err != nil {
		t.Fatal(err)
	}
	if wsResp[0] != 0x82 || wsResp[1] != 0x08 || string(wsResp[2:10]) != string(protocol.AMQPHeaderBare[:]) {
		t.Fatalf("unexpected WS AMQP header echo: %x", wsResp)
	}
}

func openTestAMQPConn(t *testing.T, srv *amqp.Server) (net.Conn, func()) {
	t.Helper()
	cConn, sConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.ServeConn(ctx, sConn)
	}()
	cleanup := func() {
		cancel()
		_ = cConn.Close()
		wg.Wait()
	}

	if _, err := cConn.Write(protocol.AMQPHeaderBare[:]); err != nil {
		cleanup()
		t.Fatal(err)
	}
	if _, err := protocol.ReadAMQPProtocolHeader(cConn); err != nil {
		cleanup()
		t.Fatal(err)
	}
	openBytes, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"test-client", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(openBytes)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		cleanup()
		t.Fatal(err)
	}
	beginBytes, _ := amqp.EncodeFrame(amqp.DescBegin, []any{nil, amqp.UInt(0), amqp.UInt(100), amqp.UInt(100)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(beginBytes)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		cleanup()
		t.Fatal(err)
	}
	return cConn, cleanup
}

func attachCBSLinks(t *testing.T, cConn net.Conn) {
	t.Helper()
	cbsTxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsTxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	cbsRxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsRxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
}

func sendCBSPutToken(t *testing.T, cConn net.Conn, delivID uint32, tokType, name, token string) int32 {
	t.Helper()
	body, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{fmt.Sprintf("cbs-%d", delivID), nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": "put-token",
			"type":      tokType,
			"name":      name,
		}},
		{Descriptor: amqp.DescAmqpValue, Value: token},
	})
	xfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(delivID), []byte{byte(delivID)}, amqp.UInt(0), false}, 0, body, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(xfer)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disposition
	respFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, payload, err := amqp.DecodePerformative(respFrame)
	if err != nil {
		t.Fatal(err)
	}
	secs, err := amqp.DecodeMessageSections(payload)
	if err != nil {
		t.Fatal(err)
	}
	app, _ := secs[amqp.DescApplicationProperties].(map[string]any)
	switch v := app["status-code"].(type) {
	case int32:
		return v
	case int64:
		return int32(v)
	default:
		t.Fatalf("missing status-code in $cbs response: %v", app)
		return 0
	}
}

func TestAMQPAuthEnforcementSecretProviderCPGuardAuditAndFlowError(t *testing.T) {
	// 1. VERIFIED_HMAC_MAPPING with nil SecretProvider MUST fail closed (401) and block attach.
	{
		cfg := servicebus.Config{
			BridgeName:   "azure-servicebus-queues",
			GCPProjectID: "test-proj",
			AuthMode:     auth.AuthModeVerifiedHMACMapping,
			SeedQueues:   []servicebus.QueueSeed{{Name: "orders"}},
		}
		drv, _ := servicebus.NewMemoryDriver(cfg)
		svc, _ := servicebus.NewService(cfg, drv, nil)
		srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)

		cConn, done := openTestAMQPConn(t, srv)
		attachCBSLinks(t, cConn)
		sasCode := sendCBSPutToken(t, cConn, 0, "servicebus.windows.net:sastoken", "orders", "SharedAccessSignature sr=orders&sig=fake&se=4102444800&skn=k1")
		if sasCode != 401 {
			t.Fatalf("expected 401 when SecretProvider is nil in VERIFIED_HMAC_MAPPING, got %d", sasCode)
		}

		// Direct attach without $cbs auth must detach with amqp:unauthorized-access
		att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"tx-1", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(att)
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
		det, _ := protocol.ReadAMQPFrame(cConn, 0)
		dDesc, dFields, _, _ := amqp.DecodePerformative(det)
		if dDesc != amqp.DescDetach || !strings.Contains(fmt.Sprint(dFields), errmap.AMQPConditionUnauthorizedAccess) {
			t.Fatalf("expected DETACH unauthorized-access, got desc=0x%x fields=%v", dDesc, dFields)
		}

		done()
		_ = srv.Close()
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = drv.Close()
	}

	// 2. VERIFIED_HMAC_MAPPING with StaticSecretProvider, AuditEmitter, and CPGuard on $management rules.
	{
		memSink := audit.NewMemorySink()
		emitter, err := audit.NewEmitter(audit.Config{
			Profile: audit.ProfileMutationsAndDenials,
			Sink:    memSink,
		})
		if err != nil {
			t.Fatal(err)
		}
		sasSecret := []byte("super-secret-sas-signing-key-32b")
		secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
			KeyID:                "RootManageSharedAccessKey",
			Secret:               sasSecret,
			TargetServiceAccount: "legacy-sb@test-proj.iam.gserviceaccount.com",
			Cloud:                auth.CloudAzure,
			PrincipalLabel:       "sas-worker@contoso.com",
		})
		defer secrets.Close()

		cfg := servicebus.Config{
			BridgeName:        "azure-servicebus-queues",
			GCPProjectID:      "test-proj",
			AuthMode:          auth.AuthModeVerifiedHMACMapping,
			MaxSBMessageBytes: 1 << 20,
			SecretProvider:    secrets,
			CPGuard:           cpguard.New(cpguard.Config{AutoProvisionDev: false, AllowDestructiveDev: false}),
			AuditEmitter:      emitter,
			SeedQueues:        []servicebus.QueueSeed{{Name: "orders"}},
			SeedTopics: []servicebus.TopicSeed{{
				Name:          "order-events",
				Subscriptions: []servicebus.SubscriptionSeed{{Name: "all"}},
			}},
		}
		drv, _ := servicebus.NewMemoryDriver(cfg)
		svc, _ := servicebus.NewService(cfg, drv, nil)
		srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)

		cConn, done := openTestAMQPConn(t, srv)
		attachCBSLinks(t, cConn)

		// Invalid SAS fails 401
		badSAS := makeTestSASToken("sb://localhost/order-events", "RootManageSharedAccessKey", []byte("wrong-key"), time.Now().Add(time.Hour))
		if code := sendCBSPutToken(t, cConn, 0, "servicebus.windows.net:sastoken", "sb://localhost/order-events", badSAS); code != 401 {
			t.Fatalf("expected 401 for bad SAS, got %d", code)
		}

		// Valid SAS succeeds 202 and authorizes order-events + subscriptions
		goodSAS := makeTestSASToken("sb://localhost/order-events", "RootManageSharedAccessKey", sasSecret, time.Now().Add(time.Hour))
		if code := sendCBSPutToken(t, cConn, 1, "servicebus.windows.net:sastoken", "sb://localhost/order-events", goodSAS); code != 202 {
			t.Fatalf("expected 202 for valid SAS, got %d", code)
		}

		// Publish to order-events and verify ce-actorsubject stamped
		txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"tx-topic", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"order-events"}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(txAtt)
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

		msgBytes, _ := amqp.EncodeMessageSections([]amqp.Described{
			{Descriptor: amqp.DescProperties, Value: []any{"m-sas-1"}},
			{Descriptor: amqp.DescData, Value: []byte("sas-hello")},
		})
		xfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(2), amqp.UInt(2), []byte{2}, amqp.UInt(0), false}, 0, msgBytes, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(xfer)
		disp, _ := protocol.ReadAMQPFrame(cConn, 0)
		_, dispFields, _, _ := amqp.DecodePerformative(disp)
		if !strings.Contains(fmt.Sprint(dispFields), "accepted") && !strings.Contains(fmt.Sprint(dispFields), "36") {
			t.Fatalf("expected accepted disposition (desc 36), got %v", dispFields)
		}
		pulled, perr := drv.Pull(context.Background(), servicebus.ParseEntityTarget("order-events/Subscriptions/all"), 1, "", 0)
		if perr != nil || len(pulled) != 1 {
			t.Fatalf("expected 1 message on order-events/Subscriptions/all, got %d err=%v", len(pulled), perr)
		}
		if gotActor := pulled[0].Message.Attributes["ce-actorsubject"]; gotActor != "sas-worker@contoso.com" {
			t.Fatalf("expected ce-actorsubject=sas-worker@contoso.com, got %q", gotActor)
		}

		// Attach $management on order-events/Subscriptions/all -> test get-rules (200), add-rule (403 cpguard deny), remove-rule (403 cpguard deny)
		mgmtTxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"mgmt-tx", amqp.UInt(3), false, amqp.UByte(0), amqp.UByte(0),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{"mgmt-reply"}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"order-events/Subscriptions/all/$management"}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(mgmtTxAtt)
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

		mgmtRxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"mgmt-rx", amqp.UInt(4), true, amqp.UByte(0), amqp.UByte(0),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{"order-events/Subscriptions/all/$management"}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"mgmt-reply"}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(mgmtRxAtt)
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

		callMgmt := func(delivID uint32, op string, body map[string]any) int32 {
			b, _ := amqp.EncodeMessageSections([]amqp.Described{
				{Descriptor: amqp.DescProperties, Value: []any{fmt.Sprintf("mg-%d", delivID), nil, "mgmt-reply"}},
				{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{"operation": op}},
				{Descriptor: amqp.DescAmqpValue, Value: body},
			})
			xf, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(3), amqp.UInt(delivID), []byte{byte(delivID)}, amqp.UInt(0), false}, 0, b, protocol.AMQPFrameTypeAMQP)
			_, _ = cConn.Write(xf)
			_, _ = protocol.ReadAMQPFrame(cConn, 0) // disposition
			rf, err := protocol.ReadAMQPFrame(cConn, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, _, pl, _ := amqp.DecodePerformative(rf)
			secs, _ := amqp.DecodeMessageSections(pl)
			app, _ := secs[amqp.DescApplicationProperties].(map[string]any)
			switch v := app["statusCode"].(type) {
			case int32:
				return v
			case int64:
				return int32(v)
			default:
				t.Fatalf("missing statusCode in $management response: %v", app)
				return 0
			}
		}

		if code := callMgmt(10, protocol.AMQPOpGetRules, map[string]any{}); code != 200 {
			t.Fatalf("get-rules statusCode=%d, want 200", code)
		}
		if code := callMgmt(11, protocol.AMQPOpAddRule, map[string]any{"rule-name": "r1", "sql-expression": "1=1"}); code != 403 {
			t.Fatalf("add-rule with AUTO_PROVISION_DEV=false statusCode=%d, want 403", code)
		}
		if code := callMgmt(12, protocol.AMQPOpRemoveRule, map[string]any{"rule-name": "$Default"}); code != 403 {
			t.Fatalf("remove-rule with ALLOW_DESTRUCTIVE_DEV=false statusCode=%d, want 403", code)
		}

		recs := memSink.Records()
		var sawAuthDeny, sawAuthAllow, sawDataWrite, sawAdminRead, sawCPGuardDeny bool
		for _, r := range recs {
			if r.Decision == audit.DecisionDeny && r.SourceOperation.Action == "AMQP.CBS.PutToken" {
				sawAuthDeny = true
			}
			if r.Decision == audit.DecisionAllow && r.Category == audit.CategoryAuth {
				sawAuthAllow = true
			}
			if r.Decision == audit.DecisionAllow && r.Category == audit.CategoryDataWrite && r.SourceOperation.Action == "AMQP.SendMessage" {
				sawDataWrite = true
			}
			if r.Decision == audit.DecisionAllow && r.Category == audit.CategoryAdminRead && r.SourceOperation.Action == "AMQP.Management."+protocol.AMQPOpGetRules {
				sawAdminRead = true
			}
			if r.Decision == audit.DecisionDeny && r.SourceOperation.Action == protocol.AMQPOpAddRule {
				sawCPGuardDeny = true
			}
		}
		if !sawAuthDeny || !sawAuthAllow || !sawDataWrite || !sawAdminRead || !sawCPGuardDeny {
			t.Fatalf("missing expected Layer 4 AMQP audit records: authDeny=%v authAllow=%v dataWrite=%v adminRead=%v cpguardDeny=%v (total=%d)",
				sawAuthDeny, sawAuthAllow, sawDataWrite, sawAdminRead, sawCPGuardDeny, len(recs))
		}

		done()
		_ = srv.Close()
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = drv.Close()
	}

	// 3. handleFlow error detaches receiver link with AMQP error instead of silently ignoring.
	{
		faultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/_debug/faults" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[{"code":"UNAVAILABLE","service":"pubsub"}]`))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer faultSrv.Close()

		cfg := servicebus.Config{
			BridgeName:   "azure-servicebus-queues",
			GCPProjectID: "test-proj",
			AuthMode:     auth.AuthModeWorkloadPassthrough,
			FaultChecker: bridgeboot.NewFaultChecker(faultSrv.URL),
			SeedQueues:   []servicebus.QueueSeed{{Name: "orders"}},
		}
		drv, _ := servicebus.NewMemoryDriver(cfg)
		svc, _ := servicebus.NewService(cfg, drv, nil)
		srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)

		cConn, done := openTestAMQPConn(t, srv)
		rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"rx-fault", amqp.UInt(5), true, amqp.UByte(0), amqp.UByte(1),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(rxAtt)
		_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

		flowBytes, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
			amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(5), amqp.UInt(0), amqp.UInt(1),
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		_, _ = cConn.Write(flowBytes)

		detFrame, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatal(err)
		}
		desc, fields, _, _ := amqp.DecodePerformative(detFrame)
		if desc != amqp.DescDetach || !strings.Contains(fmt.Sprint(fields), errmap.AMQPConditionInternalError) || !strings.Contains(fmt.Sprint(fields), "UNAVAILABLE") {
			t.Fatalf("expected DETACH with %s (UNAVAILABLE) on Flow backend error, got desc=0x%x fields=%v", errmap.AMQPConditionInternalError, desc, fields)
		}

		done()
		_ = srv.Close()
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = drv.Close()
	}

	// 4. WebSocket continuation frames > 16 MiB fail cleanly instead of accumulating unboundedly.
	{
		cfg := servicebus.Config{
			BridgeName: "azure-servicebus-queues",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		}
		drv, _ := servicebus.NewMemoryDriver(cfg)
		svc, _ := servicebus.NewService(cfg, drv, nil)
		amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)
		router := servicebus.NewRouter(svc, amqpSrv)

		authMw, _ := auth.NewAuthenticator(auth.AuthenticatorConfig{Mode: auth.AuthModeWorkloadPassthrough})
		emitter, _ := audit.NewEmitter(audit.Config{})
		pipeline, _ := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName: "azure-servicebus-queues",
				ListenAddr: "127.0.0.1:0",
				AuthMode:   auth.AuthModeWorkloadPassthrough,
			},
			Authenticator: authMw,
			AuditEmitter:  emitter,
			ErrorHandler:  router.HandleError,
		})
		ts := httptest.NewServer(pipeline)
		defer ts.Close()

		addr := strings.TrimPrefix(ts.URL, "http://")
		rawConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer rawConn.Close()

		reqStr := "GET /$servicebus/websocket HTTP/1.1\r\nHost: " + addr + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: AMQPWSB10\r\n\r\n"
		_, _ = rawConn.Write([]byte(reqStr))
		buf := make([]byte, 4096)
		_, _ = rawConn.Read(buf)

		// Send AMQP header first so wsNetConn enters frame loop
		mask := [4]byte{0x11, 0x22, 0x33, 0x44}
		hdrFrame := []byte{0x82, 0x88, mask[0], mask[1], mask[2], mask[3]}
		for i, b := range protocol.AMQPHeaderBare {
			hdrFrame = append(hdrFrame, b^mask[i&3])
		}
		_, _ = rawConn.Write(hdrFrame)
		wsResp := make([]byte, 10)
		_, _ = io.ReadFull(rawConn, wsResp)

		// Now send two fragmented 9 MiB binary frames (FIN=0, total 18 MiB > 16 MiB cap)
		chunk := bytes.Repeat([]byte("A"), 9<<20)
		writeMaskedFrag := func(opcode byte, data []byte) error {
			var f []byte
			f = append(f, opcode, 0x80|127)
			var ext [8]byte
			binary.BigEndian.PutUint64(ext[:], uint64(len(data)))
			f = append(f, ext[:]...)
			f = append(f, mask[:]...)
			masked := make([]byte, len(data))
			for i, b := range data {
				masked[i] = b ^ mask[i&3]
			}
			f = append(f, masked...)
			_, werr := rawConn.Write(f)
			return werr
		}
		_ = writeMaskedFrag(0x02, chunk)
		_ = writeMaskedFrag(0x00, chunk)

		_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		tmp := make([]byte, 16)
		_, rerr := rawConn.Read(tmp)
		if rerr == nil {
			t.Fatal("expected server to close WS connection when continuation msgBuf exceeds 16 MiB")
		}

		_ = amqpSrv.Close()
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = drv.Close()
	}
}
