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

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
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
		"aud":   "cloud-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	h := base64.RawURLEncoding.EncodeToString(hdrJSON)
	p := base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte("e2e-test-hmac-secret-0123456789abcdef"))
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
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "e2e-test-hmac-secret-0123456789abcdef")

	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret-0123456789abcdef"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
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

func TestAMQPSymbolArrayEncodingAndPostSASLHandshake(t *testing.T) {
	// 1. []amqp.Symbol must encode as AMQP array (0xe0 / 0xf0), not list (0xd0).
	var buf bytes.Buffer
	if err := amqp.EncodeValue(&buf, []amqp.Symbol{"ANONYMOUS", "PLAIN", "MSSBCBS"}); err != nil {
		t.Fatalf("EncodeValue []Symbol: %v", err)
	}
	raw := buf.Bytes()
	if len(raw) < 4 || raw[0] != 0xe0 || raw[3] != 0xa3 {
		t.Fatalf("expected 0xe0 array with 0xa3 symbol ctor, got %x", raw)
	}
	decoded, next, err := amqp.DecodeValue(raw, 0)
	if err != nil || next != len(raw) {
		t.Fatalf("DecodeValue []Symbol array: err=%v next=%d len=%d", err, next, len(raw))
	}
	arr, ok := decoded.([]any)
	if !ok || len(arr) != 3 || arr[0] != amqp.Symbol("ANONYMOUS") || arr[1] != amqp.Symbol("PLAIN") || arr[2] != amqp.Symbol("MSSBCBS") {
		t.Fatalf("unexpected decoded symbol array: %#v", decoded)
	}

	// Empty and >255-byte symbol arrays also round-trip as AMQP arrays.
	var emptyBuf bytes.Buffer
	if err := amqp.EncodeValue(&emptyBuf, []amqp.Symbol{}); err != nil {
		t.Fatal(err)
	}
	if got := emptyBuf.Bytes(); !bytes.Equal(got, []byte{0xe0, 0x02, 0x00, 0xa3}) {
		t.Fatalf("empty []Symbol encoded as %x, want e00200a3", got)
	}
	var wideBuf bytes.Buffer
	longSym := amqp.Symbol(strings.Repeat("S", 300))
	if err := amqp.EncodeValue(&wideBuf, []amqp.Symbol{longSym}); err != nil {
		t.Fatal(err)
	}
	if wideBuf.Bytes()[0] != 0xf0 {
		t.Fatalf("expected 0xf0 wide array for 300-byte symbol, got 0x%02x", wideBuf.Bytes()[0])
	}
	wideDec, _, err := amqp.DecodeValue(wideBuf.Bytes(), 0)
	if err != nil {
		t.Fatalf("DecodeValue wide symbol array: %v", err)
	}
	if wArr, ok := wideDec.([]any); !ok || len(wArr) != 1 || wArr[0] != longSym {
		t.Fatalf("unexpected wide decoded array: %#v", wideDec)
	}

	// 2. Full SASL handshake where client waits for server AMQPHeaderBare after SASL_OUTCOME (qpid-proton-j / go-amqp pattern).
	cfg := servicebus.Config{
		BridgeName: "azure-servicebus-queues",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SeedQueues: []servicebus.QueueSeed{{Name: "orders"}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)
	defer srv.Close()

	cConn, sConn := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
	_ = cConn.SetDeadline(time.Now().Add(4 * time.Second))

	if _, err := cConn.Write(protocol.AMQPHeaderSASL[:]); err != nil {
		t.Fatal(err)
	}
	gotSASLHdr, err := protocol.ReadAMQPProtocolHeader(cConn)
	if err != nil || gotSASLHdr != protocol.AMQPHeaderSASL {
		t.Fatalf("SASL header = %v err=%v", gotSASLHdr, err)
	}

	mechFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	mDesc, mFields, _, err := amqp.DecodePerformative(mechFrame)
	if err != nil || mDesc != amqp.DescSASLMechanisms || len(mFields) < 1 {
		t.Fatalf("expected SASL_MECHANISMS, got desc=0x%x fields=%v err=%v", mDesc, mFields, err)
	}
	// Confirm wire bytes encode sasl-server-mechanisms as 0xe0 array (not 0xd0 list).
	if !bytes.Contains(mechFrame.Payload, []byte{0xe0, 0x1a, 0x03, 0xa3}) {
		t.Fatalf("expected SASL_MECHANISMS payload to contain 0xe0 symbol array, got %x", mechFrame.Payload)
	}

	initBytes, _ := amqp.EncodeFrame(amqp.DescSASLInit, []any{amqp.Symbol("ANONYMOUS"), []byte{}}, 0, nil, protocol.AMQPFrameTypeSASL)
	if _, err := cConn.Write(initBytes); err != nil {
		t.Fatal(err)
	}
	outFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	oDesc, oFields, _, err := amqp.DecodePerformative(outFrame)
	if err != nil || oDesc != amqp.DescSASLOutcome || len(oFields) < 1 {
		t.Fatalf("expected SASL_OUTCOME, got desc=0x%x fields=%v err=%v", oDesc, oFields, err)
	}

	// Wait-for-server read BEFORE client writes AMQPHeaderBare (must not deadlock!).
	gotBareHdr, err := protocol.ReadAMQPProtocolHeader(cConn)
	if err != nil || gotBareHdr != protocol.AMQPHeaderBare {
		t.Fatalf("post-SASL server AMQP header = %v err=%v", gotBareHdr, err)
	}
	if _, err := cConn.Write(protocol.AMQPHeaderBare[:]); err != nil {
		t.Fatal(err)
	}

	openBytes, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"proton-client", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(openBytes); err != nil {
		t.Fatal(err)
	}
	openResp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	if d, _, _, _ := amqp.DecodePerformative(openResp); d != amqp.DescOpen {
		t.Fatalf("expected OPEN response after post-SASL exchange, got 0x%x", d)
	}
}

func TestAMQPDispositionSettlementEchoAndCBSUUIDBinary(t *testing.T) {
	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes: 1 << 20,
		SeedQueues:        []servicebus.QueueSeed{{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)
	defer srv.Close()

	cConn, done := openTestAMQPConn(t, srv)
	defer done()
	_ = cConn.SetDeadline(time.Now().Add(4 * time.Second))
	attachCBSLinks(t, cConn)

	// 1. $cbs put-token with UUID (0x98) message_id, []byte application_properties, type="jwt", and []byte SAS token body.
	rawUUID := uuid.New()
	var amqpUUID amqp.UUID
	copy(amqpUUID[:], rawUUID[:])
	sasToken := makeTestSASToken("sb://localhost/orders", "RootManageSharedAccessKey", []byte("secret-key"), time.Now().Add(time.Hour))

	cbsBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{amqpUUID, nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": []byte("put-token"),
			"type":      []byte("jwt"),
			"name":      []byte("orders"),
		}},
		{Descriptor: amqp.DescAmqpValue, Value: []byte(sasToken)},
	})
	cbsXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false}, 0, cbsBody, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(cbsXfer); err != nil {
		t.Fatal(err)
	}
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
	cbsProps, _ := cbsSecs[amqp.DescProperties].([]any)
	if len(cbsProps) <= 5 || cbsProps[5] != amqpUUID {
		t.Fatalf("expected $cbs response correlation_id=%v (%T), got %+v", amqpUUID, amqpUUID, cbsProps)
	}
	cbsApp, _ := cbsSecs[amqp.DescApplicationProperties].(map[string]any)
	if code, ok := cbsApp["status-code"]; !ok || (code != int32(202) && code != int64(202)) {
		t.Fatalf("expected $cbs status-code 202 for type=jwt SAS token in WORKLOAD_PASSTHROUGH, got %v", cbsApp)
	}

	// 2. Publish message with UUID MessageID -> Verify PeekLock DISPOSITION(settled=false) echoes settled DISPOSITION(settled=true).
	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-orders", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(txAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	msgUUID := uuid.New()
	var msgAMQPUUID amqp.UUID
	copy(msgAMQPUUID[:], msgUUID[:])
	msgBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{msgAMQPUUID}},
		{Descriptor: amqp.DescData, Value: []byte("settle-me")},
	})
	pubXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(2), amqp.UInt(1), []byte{2}, amqp.UInt(0), false}, 0, msgBody, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(pubXfer)
	pubDisp, err := protocol.ReadAMQPFrame(cConn, 0) // publish disposition
	if err != nil {
		t.Fatal(err)
	}
	if _, df, _, _ := amqp.DecodePerformative(pubDisp); len(df) < 5 {
		t.Fatalf("unexpected publish disposition: %v", df)
	} else if st, ok := df[4].(amqp.Described); !ok || st.Descriptor != amqp.DescAccepted {
		t.Fatalf("publish not accepted: %#v", df)
	}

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

	rxXfer, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	xDesc, xFields, xPayload, err := amqp.DecodePerformative(rxXfer)
	if err != nil || xDesc != amqp.DescTransfer || len(xFields) < 5 {
		t.Fatalf("expected TRANSFER, got 0x%x fields=%v err=%v", xDesc, xFields, err)
	}
	if settled, _ := xFields[4].(bool); settled {
		t.Fatalf("expected unsettled TRANSFER for rcvSettleMode=1")
	}
	rxSecs, err := amqp.DecodeMessageSections(xPayload)
	if err != nil {
		t.Fatal(err)
	}
	rxProps, _ := rxSecs[amqp.DescProperties].([]any)
	if len(rxProps) == 0 || rxProps[0] != msgUUID.String() {
		t.Fatalf("expected inbound UUID MessageID formatted as %q, got %v", msgUUID.String(), rxProps)
	}

	delivID, _ := xFields[1].(uint32)
	clientDisp, _ := amqp.EncodeFrame(amqp.DescDisposition, []any{
		true,
		amqp.UInt(delivID),
		amqp.UInt(delivID),
		false,
		amqp.Described{Descriptor: amqp.DescAccepted, Value: []any{}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(clientDisp); err != nil {
		t.Fatal(err)
	}

	echoFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected broker DISPOSITION settlement echo, got err=%v", err)
	}
	eDesc, eFields, _, err := amqp.DecodePerformative(echoFrame)
	if err != nil || eDesc != amqp.DescDisposition || len(eFields) < 5 {
		t.Fatalf("expected DISPOSITION echo, got desc=0x%x fields=%v err=%v", eDesc, eFields, err)
	}
	if role, ok := eFields[0].(bool); !ok || role {
		t.Fatalf("expected server role=false in DISPOSITION echo, got %v", eFields[0])
	}
	if settled, ok := eFields[3].(bool); !ok || !settled {
		t.Fatalf("expected settled=true in DISPOSITION echo, got %v", eFields[3])
	}
	if st, ok := eFields[4].(amqp.Described); !ok || st.Descriptor != amqp.DescAccepted {
		t.Fatalf("expected Accepted state in DISPOSITION echo, got %#v", eFields[4])
	}
}

func TestAMQPAttachMaxMessageSizeSettleModesAndURIAddress(t *testing.T) {
	const maxMsg = 1 << 20
	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes: maxMsg,
		SeedQueues:        []servicebus.QueueSeed{{Name: "canary-python", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer srv.Close()

	cConn, done := openTestAMQPConn(t, srv)
	defer done()
	_ = cConn.SetDeadline(time.Now().Add(4 * time.Second))

	// 1. $cbs attach using full URI address (amqps://127.0.0.1:5672/$cbs) as Python SDK sends.
	cbsTxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"amqps://127.0.0.1:5672/$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(cbsTxAtt); err != nil {
		t.Fatal(err)
	}
	cbsAttachResp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	aDesc, aFields, _, err := amqp.DecodePerformative(cbsAttachResp)
	if err != nil || aDesc != amqp.DescAttach {
		t.Fatalf("expected ATTACH, got 0x%x err=%v", aDesc, err)
	}
	if len(aFields) <= 10 {
		t.Fatalf("expected ATTACH response to include max-message-size at field[10], got len=%d fields=%v", len(aFields), aFields)
	}
	if gotMax, ok := aFields[10].(uint64); !ok || gotMax != uint64(maxMsg) {
		t.Fatalf("attach field[10] max-message-size = %#v (%T), want %d", aFields[10], aFields[10], maxMsg)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	cbsRxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(1), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"amqps://127.0.0.1:5672/$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsRxAtt)
	cbsRxResp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, rxF, _, _ := amqp.DecodePerformative(cbsRxResp)
	if gotSnd, _ := rxF[3].(uint8); gotSnd != 1 {
		t.Fatalf("expected echoed snd-settle-mode=1, got %#v", rxF[3])
	}
	if gotRcv, _ := rxF[4].(uint8); gotRcv != 0 {
		t.Fatalf("expected echoed rcv-settle-mode=0, got %#v", rxF[4])
	}

	sasToken := makeTestSASToken("sb://127.0.0.1/canary-python", "RootManageSharedAccessKey", []byte("secret-key"), time.Now().Add(time.Hour))
	if code := sendCBSPutToken(t, cConn, 0, "jwt", "amqps://127.0.0.1:5672/canary-python", sasToken); code != 202 {
		t.Fatalf("expected $cbs status-code 202 for URI audience, got %d", code)
	}

	// 2. Verify snd-settle-mode echoing for 1 (settled), 2 (mixed), 0 (unsettled), and nil (default 0),
	//    plus full URI target address amqps://127.0.0.1:5672/canary-python.
	modeCases := []struct {
		name       string
		handle     uint32
		isReceiver bool
		reqSnd     any
		reqRcv     any
		wantSnd    uint8
		wantRcv    uint8
	}{
		{"sender_settled", 2, false, amqp.UByte(1), amqp.UByte(0), 1, 0},
		{"sender_mixed", 3, false, amqp.UByte(2), amqp.UByte(0), 2, 0},
		{"sender_nil_defaults", 4, false, nil, nil, 0, 1},
		{"receiver_peeklock", 5, true, amqp.UByte(0), amqp.UByte(1), 0, 1},
	}
	for _, tc := range modeCases {
		addr := "amqps://127.0.0.1:5672/canary-python"
		src, dst := "", addr
		if tc.isReceiver {
			src, dst = addr, ""
		}
		att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			tc.name, amqp.UInt(tc.handle), tc.isReceiver, tc.reqSnd, tc.reqRcv,
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{src}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{dst}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if _, err := cConn.Write(att); err != nil {
			t.Fatal(err)
		}
		respFrame, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatalf("%s read attach: %v", tc.name, err)
		}
		desc, f, _, err := amqp.DecodePerformative(respFrame)
		if err != nil || desc != amqp.DescAttach {
			t.Fatalf("%s expected ATTACH, got 0x%x err=%v", tc.name, desc, err)
		}
		if len(f) <= 10 {
			t.Fatalf("%s missing field[10] max-message-size: %v", tc.name, f)
		}
		if gotMax, ok := f[10].(uint64); !ok || gotMax != uint64(maxMsg) {
			t.Fatalf("%s field[10] max-message-size=%#v, want %d", tc.name, f[10], maxMsg)
		}
		if gotSnd, ok := f[3].(uint8); !ok || gotSnd != tc.wantSnd {
			t.Fatalf("%s snd-settle-mode=%#v, want %d", tc.name, f[3], tc.wantSnd)
		}
		if gotRcv, ok := f[4].(uint8); !ok || gotRcv != tc.wantRcv {
			t.Fatalf("%s rcv-settle-mode=%#v, want %d", tc.name, f[4], tc.wantRcv)
		}
		if !tc.isReceiver {
			flowF, err := protocol.ReadAMQPFrame(cConn, 0)
			if err != nil {
				t.Fatalf("%s read flow: %v", tc.name, err)
			}
			if fd, _, _, _ := amqp.DecodePerformative(flowF); fd != amqp.DescFlow {
				t.Fatalf("%s expected FLOW after sender attach, got 0x%x", tc.name, fd)
			}
		}
	}

	// 3. Publish via URI-attached sender (handle=2, settled=true) and receive via URI-attached receiver (handle=5).
	pubBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"py-msg-1"}},
		{Descriptor: amqp.DescData, Value: []byte("hello-uri")},
	})
	pubXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(2), amqp.UInt(1), []byte{1}, amqp.UInt(0), true,
	}, 0, pubBody, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(pubXfer); err != nil {
		t.Fatal(err)
	}

	rxFlow, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(5), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(rxFlow); err != nil {
		t.Fatal(err)
	}

	rxFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	xDesc, _, xPayload, err := amqp.DecodePerformative(rxFrame)
	if err != nil || xDesc != amqp.DescTransfer {
		t.Fatalf("expected TRANSFER on URI receiver, got 0x%x err=%v", xDesc, err)
	}
	rxSecs, err := amqp.DecodeMessageSections(xPayload)
	if err != nil {
		t.Fatal(err)
	}
	if bodyBytes, _ := rxSecs[amqp.DescData].([]byte); string(bodyBytes) != "hello-uri" {
		t.Fatalf("received body=%q, want hello-uri", string(bodyBytes))
	}
}

func TestAMQPPropertiesSymbolContentTypeNilEmptyAndGroupID(t *testing.T) {
	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes: 1 << 20,
		SeedQueues:        []servicebus.QueueSeed{{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer srv.Close()

	cConn, done := openTestAMQPConn(t, srv)
	defer done()
	_ = cConn.SetDeadline(time.Now().Add(4 * time.Second))

	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-orders", amqp.UInt(0), false, amqp.UByte(1), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(txAtt); err != nil {
		t.Fatal(err)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-orders", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(1),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(rxAtt); err != nil {
		t.Fatal(err)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	// 1. Message with empty Subject, CorrelationID, ContentType, SessionID -> Properties MUST encode nil (0x40), never STR8 empty string (0xa1 0x00).
	emptyPropsBody, err := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"msg-empty-props"}},
		{Descriptor: amqp.DescData, Value: []byte("plain-body")},
	})
	if err != nil {
		t.Fatal(err)
	}
	pub1, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), true,
	}, 0, emptyPropsBody, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(pub1); err != nil {
		t.Fatal(err)
	}

	flow1, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(1), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flow1); err != nil {
		t.Fatal(err)
	}

	rx1, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, payload1, err := amqp.DecodePerformative(rx1)
	if err != nil {
		t.Fatal(err)
	}
	secs1, err := amqp.DecodeMessageSections(payload1)
	if err != nil {
		t.Fatal(err)
	}
	props1, ok := secs1[amqp.DescProperties].([]any)
	if !ok || len(props1) < 13 {
		t.Fatalf("expected 13-field Properties section, got %#v", secs1[amqp.DescProperties])
	}
	if props1[0] != "msg-empty-props" {
		t.Fatalf("props1[0] message-id = %#v, want msg-empty-props", props1[0])
	}
	for _, idx := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12} {
		if props1[idx] != nil {
			t.Fatalf("props1[%d] = %#v (%T), want nil for empty/unset AMQP Properties field", idx, props1[idx], props1[idx])
		}
	}
	// Verify raw wire bytes of DescProperties contain zero empty-STR8 (0xa1 0x00) encodings.
	// Slice only the DescProperties section to avoid random clock-byte collisions in MessageAnnotations (x-opt-sequence-number).
	var descPropsRaw []byte
	for pos := 0; pos < len(payload1); {
		val, next, derr := amqp.DecodeValue(payload1, pos)
		if derr != nil {
			t.Fatalf("DecodeValue(%d): %v", pos, derr)
		}
		if d, ok := val.(amqp.Described); ok && d.Descriptor == amqp.DescProperties {
			descPropsRaw = payload1[pos:next]
			break
		}
		pos = next
	}
	if len(descPropsRaw) == 0 {
		t.Fatalf("DescProperties section not found in wire payload %x", payload1)
	}
	if bytes.Contains(descPropsRaw, []byte{0xa1, 0x00}) {
		t.Fatalf("DescProperties wire bytes unexpectedly contain empty STR8 (0xa1 0x00): %x", descPropsRaw)
	}

	// 2. Message with non-empty ContentType (Symbol), Subject, CorrelationID, and SessionID (at group-id index 10).
	fullPropsBody, err := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{
			"msg-full-props",                // 0: message-id
			nil,                             // 1: user-id
			nil,                             // 2: to
			"order.created",                 // 3: subject
			nil,                             // 4: reply-to
			"corr-42",                       // 5: correlation-id
			amqp.Symbol("application/json"), // 6: content-type (symbol)
			nil, nil, nil,                   // 7..9
			"sess-99", // 10: group-id
		}},
		{Descriptor: amqp.DescData, Value: []byte(`{"ok":true}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	pub2, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(1), []byte{2}, amqp.UInt(0), true,
	}, 0, fullPropsBody, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(pub2); err != nil {
		t.Fatal(err)
	}

	flow2, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(1), amqp.UInt(1), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flow2); err != nil {
		t.Fatal(err)
	}

	rx2, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, payload2, err := amqp.DecodePerformative(rx2)
	if err != nil {
		t.Fatal(err)
	}
	secs2, err := amqp.DecodeMessageSections(payload2)
	if err != nil {
		t.Fatal(err)
	}
	props2, ok := secs2[amqp.DescProperties].([]any)
	if !ok || len(props2) < 13 {
		t.Fatalf("expected 13-field Properties section, got %#v", secs2[amqp.DescProperties])
	}
	if props2[0] != "msg-full-props" {
		t.Fatalf("props2[0] message-id = %#v, want msg-full-props", props2[0])
	}
	if props2[3] != "order.created" {
		t.Fatalf("props2[3] subject = %#v, want order.created", props2[3])
	}
	if props2[5] != "corr-42" {
		t.Fatalf("props2[5] correlation-id = %#v, want corr-42", props2[5])
	}
	ctSym, ok := props2[6].(amqp.Symbol)
	if !ok || ctSym != amqp.Symbol("application/json") {
		t.Fatalf("props2[6] content-type = %#v (%T), want amqp.Symbol(\"application/json\")", props2[6], props2[6])
	}
	if props2[7] != nil {
		t.Fatalf("props2[7] content-encoding = %#v, want nil", props2[7])
	}
	if props2[10] != "sess-99" {
		t.Fatalf("props2[10] group-id (SessionID) = %#v, want sess-99", props2[10])
	}
	if props2[12] != nil {
		t.Fatalf("props2[12] reply-to-group-id = %#v, want nil", props2[12])
	}
	// Verify raw wire encoding uses SYM8 (0xa3) for content-type, never STR8 (0xa1).
	wantSymWire := append([]byte{0xa3, byte(len("application/json"))}, []byte("application/json")...)
	badStrWire := append([]byte{0xa1, byte(len("application/json"))}, []byte("application/json")...)
	if !bytes.Contains(payload2, wantSymWire) {
		t.Fatalf("expected raw wire payload to contain SYM8 content-type %x, got %x", wantSymWire, payload2)
	}
	if bytes.Contains(payload2, badStrWire) {
		t.Fatalf("raw wire payload must not encode content-type as STR8 %x: %x", badStrWire, payload2)
	}
}

func TestAMQPDescErrorCarriesOriginInfoAndSuppression(t *testing.T) {
	for _, tc := range []struct {
		name         string
		suppress     bool
		wantInfoOrig string
	}{
		{name: "emits_origin_in_info", suppress: false, wantInfoOrig: string(errmap.OriginBridgeAuth)},
		{name: "suppresses_origin_when_configured", suppress: true, wantInfoOrig: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := servicebus.Config{
				BridgeName:                "azure-servicebus-queues",
				GCPProjectID:              "test-proj",
				AuthMode:                  auth.AuthModeFederatedPrincipal,
				SuppressDiagnosticHeaders: tc.suppress,
				SeedQueues:                []servicebus.QueueSeed{{Name: "orders"}},
			}
			drv, err := servicebus.NewMemoryDriver(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer drv.Close()
			svc, err := servicebus.NewService(cfg, drv, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer svc.LeaseManager().Shutdown(context.Background())
			defer svc.Close()

			srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)
			defer srv.Close()

			cConn, done := openTestAMQPConn(t, srv)
			defer done()

			// Attach without $cbs auth in FEDERATED_PRINCIPAL mode -> DETACH with DescError
			att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
				"unauth-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
				amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
				amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
			}, 0, nil, protocol.AMQPFrameTypeAMQP)
			if _, err := cConn.Write(att); err != nil {
				t.Fatal(err)
			}
			if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
				t.Fatal(err)
			}
			detFrame, err := protocol.ReadAMQPFrame(cConn, 0)
			if err != nil {
				t.Fatal(err)
			}
			desc, fields, _, err := amqp.DecodePerformative(detFrame)
			if err != nil || desc != amqp.DescDetach || len(fields) < 3 {
				t.Fatalf("expected DETACH with error, got desc=0x%x fields=%v err=%v", desc, fields, err)
			}
			dErr, ok := fields[2].(amqp.Described)
			if !ok {
				t.Fatalf("expected Described DescError, got %T (%v)", fields[2], fields[2])
			}
			errFields, ok := dErr.Value.([]any)
			if !ok {
				t.Fatalf("expected []any error fields, got %T", dErr.Value)
			}
			if tc.wantInfoOrig == "" {
				if len(errFields) > 2 {
					t.Fatalf("expected info map omitted when suppressed, got %v", errFields)
				}
				return
			}
			if len(errFields) < 3 {
				t.Fatalf("expected 3-element DescError with info map, got %v", errFields)
			}
			infoMap, ok := errFields[2].(map[string]any)
			if !ok {
				t.Fatalf("expected decoded info map, got %T (%v)", errFields[2], errFields[2])
			}
			if infoMap["x-bridge-error-origin"] != tc.wantInfoOrig {
				t.Fatalf("info[x-bridge-error-origin] = %v, want %q", infoMap["x-bridge-error-origin"], tc.wantInfoOrig)
			}
		})
	}
}

func TestAMQPContinuousReceiverLinkCreditPump(t *testing.T) {
	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes: 1 << 20,
		SeedQueues:        []servicebus.QueueSeed{{Name: "orders"}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), 1<<20)
	defer srv.Close()

	cConn, done := openTestAMQPConn(t, srv)
	defer done()

	// Attach receiver link and grant credit=1 BEFORE any message is published.
	attRx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-pump", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(1),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(attRx); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}

	flowRx, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(1), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flowRx); err != nil {
		t.Fatal(err)
	}

	// Publish asynchronously after the initial FLOW returned empty.
	pubErrCh := make(chan error, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, perr := svc.SendMessage(context.Background(), "orders", servicebus.Message{
			MessageID: "pump-msg-1",
			Body:      []byte("async-pumped-body"),
		})
		pubErrCh <- perr
	}()

	_ = cConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	rxFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if perr := <-pubErrCh; perr != nil {
		t.Fatalf("SendMessage failed: %v", perr)
	}
	if err != nil {
		t.Fatalf("expected async TRANSFER via link credit pump, got err=%v", err)
	}
	desc, _, payload, err := amqp.DecodePerformative(rxFrame)
	if err != nil || desc != amqp.DescTransfer {
		t.Fatalf("expected TRANSFER frame, got desc=0x%x err=%v", desc, err)
	}
	secs, err := amqp.DecodeMessageSections(payload)
	if err != nil {
		t.Fatal(err)
	}
	if body, ok := secs[amqp.DescData].([]byte); !ok || string(body) != "async-pumped-body" {
		t.Fatalf("pumped body = %#v, want async-pumped-body", secs[amqp.DescData])
	}
}

func TestAMQPPumpErrorDetachNoDeadlock(t *testing.T) {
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
		SeedQueues:        []servicebus.QueueSeed{{Name: "orders"}},
	}
	drv, err := servicebus.NewMemoryDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.LeaseManager().Shutdown(context.Background())
	defer svc.Close()

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	cConn, done := openTestAMQPConn(t, srv)
	_ = cConn.SetDeadline(time.Now().Add(4 * time.Second))
	attachCBSLinks(t, cConn)

	goodSAS := makeTestSASToken("sb://localhost/orders", "RootManageSharedAccessKey", sasSecret, time.Now().Add(time.Hour))
	if code := sendCBSPutToken(t, cConn, 0, "servicebus.windows.net:sastoken", "orders", goodSAS); code != 202 {
		t.Fatalf("expected 202 for valid SAS token, got %d", code)
	}

	// Attach receiver link and start the background pump with credit > 0 on an empty queue.
	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-orders", amqp.UInt(2), true, amqp.UByte(0), amqp.UByte(1),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(rxAtt); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}

	flowRx, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(2), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flowRx); err != nil {
		t.Fatal(err)
	}

	// Allow pump goroutine to start and enter its polling loop.
	time.Sleep(80 * time.Millisecond)

	// Revoke CBS auth via an invalid put-token so deliverForLink errors inside ensureLinkPump.
	badSAS := makeTestSASToken("sb://localhost/orders", "RootManageSharedAccessKey", []byte("wrong-key"), time.Now().Add(time.Hour))
	if code := sendCBSPutToken(t, cConn, 1, "servicebus.windows.net:sastoken", "orders", badSAS); code != 401 {
		t.Fatalf("expected 401 for invalid SAS token, got %d", code)
	}

	// Pump must emit DETACH(amqp:unauthorized-access) promptly without self-deadlocking.
	_ = cConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	detFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected DETACH frame after pump error, got err=%v", err)
	}
	desc, fields, _, err := amqp.DecodePerformative(detFrame)
	if err != nil || desc != amqp.DescDetach {
		t.Fatalf("expected DescDetach (0x16), got desc=0x%x err=%v fields=%v", desc, err, fields)
	}
	if h, ok := fields[0].(uint32); !ok || h != 2 {
		t.Fatalf("expected DETACH for handle 2, got %v", fields)
	}
	if !strings.Contains(fmt.Sprint(fields), errmap.AMQPConditionUnauthorizedAccess) {
		t.Fatalf("expected %s in DETACH error, got %v", errmap.AMQPConditionUnauthorizedAccess, fields)
	}

	// Verify server shutdown completes cleanly with zero leaked/deadlocked pump goroutines.
	closedCh := make(chan struct{})
	go func() {
		done()
		_ = srv.Close()
		close(closedCh)
	}()
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for AMQP server Close() after pump error detach")
	}
}

func TestAMQPConcurrentFlowCreditReplenishment(t *testing.T) {
	t.Run("overlapping_same_window_never_overdelivers", func(t *testing.T) {
		cfg := servicebus.Config{
			BridgeName:        "azure-servicebus-queues",
			GCPProjectID:      "test-proj",
			AuthMode:          auth.AuthModeWorkloadPassthrough,
			MaxSBMessageBytes: 1 << 20,
			SeedQueues:        []servicebus.QueueSeed{{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
		}
		drv, err := servicebus.NewMemoryDriver(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer drv.Close()
		svc, err := servicebus.NewService(cfg, drv, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer svc.LeaseManager().Shutdown(context.Background())
		defer svc.Close()

		srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
		defer srv.Close()

		cConn, done := openTestAMQPConn(t, srv)
		defer done()

		rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"rx-orders", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(1),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if _, err := cConn.Write(rxAtt); err != nil {
			t.Fatal(err)
		}
		if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
			t.Fatal(err)
		}

		// Publish 20 messages concurrently while sending overlapping FLOW frames for credit=5.
		pubDone := make(chan error, 1)
		go func() {
			for i := range 20 {
				if _, perr := svc.SendMessage(context.Background(), "orders", servicebus.Message{
					MessageID: fmt.Sprintf("msg-%d", i),
					Body:      []byte(fmt.Sprintf("payload-%d", i)),
				}); perr != nil {
					pubDone <- perr
					return
				}
				if i%4 == 0 {
					time.Sleep(5 * time.Millisecond)
				}
			}
			pubDone <- nil
		}()

		const grantedCredit = 5
		flowDone := make(chan error, 1)
		go func() {
			for range 6 {
				flowBytes, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
					amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100),
					amqp.UInt(1), amqp.UInt(0), amqp.UInt(grantedCredit),
				}, 0, nil, protocol.AMQPFrameTypeAMQP)
				if _, werr := cConn.Write(flowBytes); werr != nil {
					flowDone <- werr
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			flowDone <- nil
		}()

		var delivIDs []uint32
		for {
			_ = cConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			f, rerr := protocol.ReadAMQPFrame(cConn, 0)
			if rerr != nil {
				var ne net.Error
				if errors.As(rerr, &ne) && ne.Timeout() {
					break
				}
				t.Fatalf("read frame: %v", rerr)
			}
			desc, fields, _, derr := amqp.DecodePerformative(f)
			if derr != nil {
				t.Fatalf("decode frame: %v", derr)
			}
			if desc != amqp.DescTransfer {
				t.Fatalf("unexpected performative 0x%x fields=%v", desc, fields)
			}
			id, ok := fields[1].(uint32)
			if !ok {
				t.Fatalf("missing delivery-id in TRANSFER: %v", fields)
			}
			delivIDs = append(delivIDs, id)
		}
		_ = cConn.SetReadDeadline(time.Time{})

		if perr := <-pubDone; perr != nil {
			t.Fatalf("publisher failed: %v", perr)
		}
		if ferr := <-flowDone; ferr != nil {
			t.Fatalf("flow writer failed: %v", ferr)
		}
		if len(delivIDs) != grantedCredit {
			t.Fatalf("delivered %d messages, want exactly %d (never exceed granted link-credit)", len(delivIDs), grantedCredit)
		}
		for i, id := range delivIDs {
			if id != uint32(i) {
				t.Fatalf("non-monotonic delivery-id at index %d: got %d, full=%v", i, id, delivIDs)
			}
		}
	})

	t.Run("overlapping_advancing_replenishment_monotonic", func(t *testing.T) {
		cfg := servicebus.Config{
			BridgeName:        "azure-servicebus-queues",
			GCPProjectID:      "test-proj",
			AuthMode:          auth.AuthModeWorkloadPassthrough,
			MaxSBMessageBytes: 1 << 20,
			SeedQueues:        []servicebus.QueueSeed{{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
		}
		drv, err := servicebus.NewMemoryDriver(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer drv.Close()
		svc, err := servicebus.NewService(cfg, drv, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer svc.LeaseManager().Shutdown(context.Background())
		defer svc.Close()

		for i := range 20 {
			if _, perr := svc.SendMessage(context.Background(), "orders", servicebus.Message{
				MessageID: fmt.Sprintf("rep-%d", i),
				Body:      []byte(fmt.Sprintf("rep-payload-%d", i)),
			}); perr != nil {
				t.Fatal(perr)
			}
		}

		srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
		defer srv.Close()

		cConn, done := openTestAMQPConn(t, srv)
		defer done()

		rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
			"rx-orders", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(1),
			amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
			amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if _, err := cConn.Write(rxAtt); err != nil {
			t.Fatal(err)
		}
		if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
			t.Fatal(err)
		}

		flowSteps := []struct {
			dc     uint32
			credit uint32
		}{
			{0, 3},
			{1, 3},
			{2, 4},
			{4, 4},
			{4, 4}, // overlapping duplicate window
			{6, 5}, // final window = 6 + 5 = 11
		}
		const wantTotal = 11

		flowDone := make(chan error, 1)
		go func() {
			for _, step := range flowSteps {
				flowBytes, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
					amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100),
					amqp.UInt(1), amqp.UInt(step.dc), amqp.UInt(step.credit),
				}, 0, nil, protocol.AMQPFrameTypeAMQP)
				if _, werr := cConn.Write(flowBytes); werr != nil {
					flowDone <- werr
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
			flowDone <- nil
		}()

		var delivIDs []uint32
		for {
			_ = cConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			f, rerr := protocol.ReadAMQPFrame(cConn, 0)
			if rerr != nil {
				var ne net.Error
				if errors.As(rerr, &ne) && ne.Timeout() {
					break
				}
				t.Fatalf("read frame: %v", rerr)
			}
			desc, fields, _, derr := amqp.DecodePerformative(f)
			if derr != nil {
				t.Fatalf("decode frame: %v", derr)
			}
			if desc != amqp.DescTransfer {
				t.Fatalf("unexpected performative 0x%x fields=%v", desc, fields)
			}
			id, ok := fields[1].(uint32)
			if !ok {
				t.Fatalf("missing delivery-id in TRANSFER: %v", fields)
			}
			delivIDs = append(delivIDs, id)
		}
		_ = cConn.SetReadDeadline(time.Time{})

		if ferr := <-flowDone; ferr != nil {
			t.Fatalf("flow writer failed: %v", ferr)
		}
		if len(delivIDs) != wantTotal {
			t.Fatalf("delivered %d messages, want %d", len(delivIDs), wantTotal)
		}
		for i, id := range delivIDs {
			if id != uint32(i) {
				t.Fatalf("non-monotonic delivery-id at index %d: got %d, full=%v", i, id, delivIDs)
			}
		}
	})
}
