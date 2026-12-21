package amqp_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func sendMasked1ByteWSFragments(t *testing.T, conn net.Conn, data []byte) {
	t.Helper()
	if len(data) == 0 {
		return
	}
	mask := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for i, b := range data {
		var hdrByte byte
		switch {
		case len(data) == 1:
			hdrByte = 0x82 // fin=true, opcode=binary
		case i == 0:
			hdrByte = 0x02 // fin=false, opcode=binary
		case i == len(data)-1:
			hdrByte = 0x80 // fin=true, opcode=continuation
		default:
			hdrByte = 0x00 // fin=false, opcode=continuation
		}
		frame := [7]byte{
			hdrByte,
			0x81, // masked=1, len=1
			mask[0], mask[1], mask[2], mask[3],
			b ^ mask[0],
		}
		if _, err := conn.Write(frame[:]); err != nil {
			t.Fatalf("write 1-byte ws fragment %d/%d: %v", i, len(data), err)
		}
	}
}

func readWSBinaryPayload(t *testing.T, r io.Reader) []byte {
	t.Helper()
	var msg bytes.Buffer
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			t.Fatalf("read ws frame header: %v", err)
		}
		fin := (hdr[0] & 0x80) != 0
		opcode := hdr[0] & 0x0f
		length := uint64(hdr[1] & 0x7f)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(r, ext[:]); err != nil {
				t.Fatalf("read ws ext16: %v", err)
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(r, ext[:]); err != nil {
				t.Fatalf("read ws ext64: %v", err)
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		payload := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(r, payload); err != nil {
				t.Fatalf("read ws payload: %v", err)
			}
		}
		if opcode == 0x09 { // Ping
			continue
		}
		msg.Write(payload)
		if fin {
			return msg.Bytes()
		}
	}
}

type goroutineSnapshot map[uint64]string

func captureGoroutines() goroutineSnapshot {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}
	res := make(goroutineSnapshot)
	blocks := strings.Split(string(buf), "\n\n")
	for _, blk := range blocks {
		blk = strings.TrimSpace(blk)
		if !strings.HasPrefix(blk, "goroutine ") {
			continue
		}
		rest := strings.TrimPrefix(blk, "goroutine ")
		sp := strings.IndexByte(rest, ' ')
		if sp <= 0 {
			continue
		}
		id, err := strconv.ParseUint(rest[:sp], 10, 64)
		if err != nil {
			continue
		}
		res[id] = blk
	}
	return res
}

func isRuntimeBackgroundStack(stk string) bool {
	return strings.Contains(stk, "runtime.gcBgMarkWorker") ||
		strings.Contains(stk, "runtime.bgsweep") ||
		strings.Contains(stk, "runtime.bgscavenge") ||
		strings.Contains(stk, "runtime.runfinq") ||
		strings.Contains(stk, "runtime.forcegchelper") ||
		strings.Contains(stk, "runtime.ensureSigM") ||
		strings.Contains(stk, "os/signal.signal_recv") ||
		strings.Contains(stk, "testing.(*T).Run") ||
		strings.Contains(stk, "testing.tRunner") ||
		strings.Contains(stk, "created by runtime.")
}

func assertNoLeakedGoroutinesSince(t *testing.T, label string, baseline goroutineSnapshot) {
	t.Helper()
	var leaked []string
	deadline := time.Now().Add(2 * time.Second)
	for {
		leaked = leaked[:0]
		cur := captureGoroutines()
		for id, stk := range cur {
			if _, existed := baseline[id]; existed {
				continue
			}
			if isRuntimeBackgroundStack(stk) || strings.Contains(stk, "captureGoroutines") {
				continue
			}
			leaked = append(leaked, stk)
		}
		if len(leaked) == 0 || time.Now().After(deadline) {
			break
		}
		runtime.GC()
		time.Sleep(25 * time.Millisecond)
	}
	if len(leaked) > 0 {
		t.Fatalf("%s: %d leaked goroutine(s):\n%s", label, len(leaked), strings.Join(leaked, "\n---\n"))
	}
}

func TestAMQPMultiFrame512KiBTransferAndBounds(t *testing.T) {
	cfg := servicebus.Config{
		BridgeName:           "azure-servicebus-queues",
		GCPProjectID:         "test-proj",
		AuthMode:             auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:    1 << 20,
		MaxQueueMessageBytes: 1 << 20,
		SeedQueues:           []servicebus.QueueSeed{{Name: "orders", LockDurationSeconds: 60, MaxDeliveryCount: 10}},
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
	_ = cConn.SetDeadline(time.Now().Add(5 * time.Second))

	// Attach sender on handle=0
	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-512k", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(txAtt); err != nil {
		t.Fatal(err)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	// Build a 512 KiB message (32 frames with max-frame-size = 16384; reserve 2 KiB for AMQP sections + frame headers).
	const maxFrameSize = 16384
	const numFrames = 32
	body := make([]byte, 512*1024-2048)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(body)

	msgBytes, err := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"msg-512k"}},
		{Descriptor: amqp.DescData, Value: body},
	})
	if err != nil {
		t.Fatal(err)
	}

	chunkSize := (len(msgBytes) + numFrames - 1) / numFrames
	for i := 0; i < numFrames; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if end > len(msgBytes) {
			end = len(msgBytes)
		}
		chunk := msgBytes[start:end]
		more := i < numFrames-1

		var fields []any
		if i == 0 {
			fields = []any{
				amqp.UInt(0),  // handle
				amqp.UInt(42), // delivery-id (frame 0 only!)
				[]byte{0x2a},  // delivery-tag
				amqp.UInt(0),  // message-format
				false,         // settled
				more,          // more
			}
		} else {
			// Continuation frames omit delivery-id, delivery-tag, message-format, settled.
			fields = []any{
				amqp.UInt(0), // handle
				nil,          // delivery-id
				nil,          // delivery-tag
				nil,          // message-format
				nil,          // settled
				more,         // more
			}
		}
		xf, err := amqp.EncodeFrame(amqp.DescTransfer, fields, 0, chunk, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			t.Fatal(err)
		}
		if len(xf) > maxFrameSize {
			t.Fatalf("frame %d len=%d exceeds max-frame-size=%d", i, len(xf), maxFrameSize)
		}
		if _, err := cConn.Write(xf); err != nil {
			t.Fatalf("write frame %d: %v", i, err)
		}
	}

	disp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("read disposition after 32 frames: %v", err)
	}
	dDesc, dFields, _, err := amqp.DecodePerformative(disp)
	if err != nil || dDesc != amqp.DescDisposition || len(dFields) < 5 {
		t.Fatalf("expected DISPOSITION, got desc=0x%x fields=%v err=%v", dDesc, dFields, err)
	}
	if id, ok := dFields[1].(uint32); !ok || id != 42 {
		t.Fatalf("disposition delivery-id = %#v, want frame-0 delivery-id 42", dFields[1])
	}
	if st, ok := dFields[4].(amqp.Described); !ok || st.Descriptor != amqp.DescAccepted {
		t.Fatalf("expected Accepted disposition, got %#v", dFields[4])
	}

	// Verify lossless reassembly via PeekLock pull.
	entries, err := svc.ReceivePeekLock(context.Background(), "orders", 1, "", time.Second, "verifier")
	if err != nil || len(entries) != 1 {
		t.Fatalf("ReceivePeekLock: len=%d err=%v", len(entries), err)
	}
	gotSum := sha256.Sum256(entries[0].Message.Body)
	if gotSum != wantSum {
		t.Fatalf("reassembled payload SHA-256 mismatch: got %x, want %x", gotSum, wantSum)
	}
	if entries[0].Message.MessageID != "msg-512k" {
		t.Fatalf("MessageID = %q, want msg-512k", entries[0].Message.MessageID)
	}
	_ = svc.CompleteMessage(context.Background(), entries[0].LockToken, 0)

	// Verify Detach mid-transfer cleanly resets partial buffer.
	partFrame, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(43), []byte{0x2b}, amqp.UInt(0), false, true,
	}, 0, []byte("partial-garbage"), protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(partFrame)
	detFrame, _ := amqp.EncodeFrame(amqp.DescDetach, []any{amqp.UInt(0), true}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(detFrame)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatalf("read detach echo: %v", err)
	}

	// Re-attach handle=0 and verify a fresh single-frame transfer succeeds with no stale partial bytes.
	if _, err := cConn.Write(txAtt); err != nil {
		t.Fatal(err)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	cleanBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"msg-after-detach"}},
		{Descriptor: amqp.DescData, Value: []byte("clean-after-detach")},
	})
	cleanXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(44), []byte{0x2c}, amqp.UInt(0), false, false,
	}, 0, cleanBody, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cleanXfer)
	cleanDisp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, cdf, _, _ := amqp.DecodePerformative(cleanDisp)
	if st, ok := cdf[4].(amqp.Described); !ok || st.Descriptor != amqp.DescAccepted {
		t.Fatalf("expected Accepted after detach reset, got %#v", cdf)
	}

	// Verify > 16 MiB multi-frame transfer is rejected with MessageSizeExceeded.
	_ = cConn.SetDeadline(time.Now().Add(20 * time.Second))
	chunk1M := bytes.Repeat([]byte("M"), 1_000_000)
	for i := 0; i < 17; i++ {
		var f []any
		if i == 0 {
			f = []any{amqp.UInt(0), amqp.UInt(45), []byte{0x2d}, amqp.UInt(0), false, true}
		} else {
			f = []any{amqp.UInt(0), nil, nil, nil, nil, true}
		}
		xf, _ := amqp.EncodeFrame(amqp.DescTransfer, f, 0, chunk1M, protocol.AMQPFrameTypeAMQP)
		if _, err := cConn.Write(xf); err != nil {
			break
		}
	}
	rejFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected Rejected disposition for > 16 MiB transfer: %v", err)
	}
	rDesc, rFields, _, _ := amqp.DecodePerformative(rejFrame)
	if rDesc != amqp.DescDisposition || !strings.Contains(fmt.Sprint(rFields), errmap.AMQPConditionMessageSizeExceeded) {
		t.Fatalf("expected Rejected(MessageSizeExceeded), got desc=0x%x fields=%v", rDesc, rFields)
	}
	detOversize, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected DETACH after MessageSizeExceeded: %v", err)
	}
	doDesc, doFields, _, _ := amqp.DecodePerformative(detOversize)
	if doDesc != amqp.DescDetach || !strings.Contains(fmt.Sprint(doFields), errmap.AMQPConditionMessageSizeExceeded) {
		t.Fatalf("expected DETACH(MessageSizeExceeded), got desc=0x%x fields=%v", doDesc, doFields)
	}
}

func TestAMQPCreditStarvationAndMidFlightCBSRefresh(t *testing.T) {
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret-0123456789abcdef"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer jwks.Close()

	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeFederatedPrincipal,
		MaxSBMessageBytes: 1 << 20,
		JWKSVerifier:      jwks,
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

	// Seed 50 messages before receiver connects.
	for i := 0; i < 50; i++ {
		if _, err := svc.SendMessage(context.Background(), "orders", servicebus.Message{
			MessageID: fmt.Sprintf("starve-%02d", i),
			Body:      []byte(fmt.Sprintf("payload-%02d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	srv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer srv.Close()

	cConn, done := openTestAMQPConn(t, srv)
	defer done()
	attachCBSLinks(t, cConn)

	// Initial CBS JWT
	if code := sendCBSPutToken(t, cConn, 0, "jwt", "orders", makeTestAMQPJWT(t, "alice-1@contoso.com")); code != 202 {
		t.Fatalf("initial CBS status = %d, want 202", code)
	}

	// Attach PeekLock receiver on handle=2
	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-starve", amqp.UInt(2), true, amqp.UByte(0), amqp.UByte(1),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"orders"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{""}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(rxAtt); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}

	// 1. FLOW link-credit=0 with 50 queued -> MUST push 0 messages!
	flow0, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100),
		amqp.UInt(2), amqp.UInt(0), amqp.UInt(0),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flow0); err != nil {
		t.Fatal(err)
	}
	_ = cConn.SetReadDeadline(time.Now().Add(180 * time.Millisecond))
	if f, err := protocol.ReadAMQPFrame(cConn, 0); err == nil {
		t.Fatalf("expected 0 pushed frames while link-credit=0, got %+v", f)
	}
	_ = cConn.SetReadDeadline(time.Now().Add(5 * time.Second))

	// 2. Grant link-credit=5 -> receive 5 unsettled deliveries.
	flow5, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100),
		amqp.UInt(2), amqp.UInt(0), amqp.UInt(5),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flow5); err != nil {
		t.Fatal(err)
	}

	var unsettledIDs []uint32
	for len(unsettledIDs) < 5 {
		xf, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatalf("read initial 5 deliveries (%d/5): %v", len(unsettledIDs), err)
		}
		desc, fields, _, _ := amqp.DecodePerformative(xf)
		if desc != amqp.DescTransfer {
			t.Fatalf("expected TRANSFER, got 0x%x", desc)
		}
		unsettledIDs = append(unsettledIDs, fields[1].(uint32))
	}

	// Confirm no 6th frame is pushed when credit is exhausted.
	_ = cConn.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if f, err := protocol.ReadAMQPFrame(cConn, 0); err == nil {
		t.Fatalf("expected 0 extra frames after 5 deliveries consumed credit, got %+v", f)
	}
	_ = cConn.SetReadDeadline(time.Now().Add(5 * time.Second))

	// 3. Rotate /$cbs JWT mid-flight while 5 deliveries remain unsettled!
	if code := sendCBSPutToken(t, cConn, 1, "jwt", "orders", makeTestAMQPJWT(t, "alice-rotated@contoso.com")); code != 202 {
		t.Fatalf("mid-flight CBS refresh status = %d, want 202", code)
	}

	// Enqueue 5 more messages so remaining queue count is 50 (total 55 with the 5 unsettled).
	for i := 50; i < 55; i++ {
		if _, err := svc.SendMessage(context.Background(), "orders", servicebus.Message{
			MessageID: fmt.Sprintf("starve-%02d", i),
			Body:      []byte(fmt.Sprintf("payload-%02d", i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 4. Grant link-credit=50 (delivery-count=5) -> receive remaining 50 deliveries.
	flow50, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100),
		amqp.UInt(2), amqp.UInt(5), amqp.UInt(50),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(flow50); err != nil {
		t.Fatal(err)
	}

	for len(unsettledIDs) < 55 {
		xf, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatalf("read remaining 50 deliveries (%d/55): %v", len(unsettledIDs), err)
		}
		desc, fields, _, _ := amqp.DecodePerformative(xf)
		if desc != amqp.DescTransfer {
			t.Fatalf("expected TRANSFER, got 0x%x", desc)
		}
		unsettledIDs = append(unsettledIDs, fields[1].(uint32))
	}

	// 5. Settle all 55 deliveries cleanly.
	for _, did := range unsettledIDs {
		disp, _ := amqp.EncodeFrame(amqp.DescDisposition, []any{
			true, amqp.UInt(did), amqp.UInt(did), false,
			amqp.Described{Descriptor: amqp.DescAccepted, Value: []any{}},
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if _, err := cConn.Write(disp); err != nil {
			t.Fatal(err)
		}
		echo, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatalf("read settlement echo for %d: %v", did, err)
		}
		eDesc, eFields, _, _ := amqp.DecodePerformative(echo)
		if eDesc != amqp.DescDisposition || eFields[3] != true {
			t.Fatalf("unexpected settlement echo for %d: desc=0x%x fields=%v", did, eDesc, eFields)
		}
	}

	rem, err := svc.ReceivePeekLock(context.Background(), "orders", 1, "", 50*time.Millisecond, "check-empty")
	if err != nil {
		t.Fatal(err)
	}
	if len(rem) != 0 {
		t.Fatalf("expected 0 messages remaining after settling all 55, got %d", len(rem))
	}
}

func TestAMQP1ByteWebSocketFragmentation(t *testing.T) {
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret-0123456789abcdef"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer jwks.Close()

	cfg := servicebus.Config{
		BridgeName:        "azure-servicebus-queues",
		GCPProjectID:      "test-proj",
		AuthMode:          auth.AuthModeFederatedPrincipal,
		MaxSBMessageBytes: 1 << 20,
		JWKSVerifier:      jwks,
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

	amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	defer amqpSrv.Close()
	router := servicebus.NewRouter(svc, amqpSrv)

	authMw, _ := auth.NewAuthenticator(auth.AuthenticatorConfig{Mode: auth.AuthModeWorkloadPassthrough})
	emitter, _ := audit.NewEmitter(audit.Config{})
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-servicebus-queues",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		},
		Authenticator: authMw,
		AuditEmitter:  emitter,
		ErrorHandler:  router.HandleError,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pipeline.Telemetry.Shutdown(context.Background())

	ts := httptest.NewServer(pipeline)
	defer ts.Close()

	addr := strings.TrimPrefix(ts.URL, "http://")
	rawConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	_ = rawConn.SetDeadline(time.Now().Add(5 * time.Second))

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

	var hdrBuf bytes.Buffer
	tmp := make([]byte, 1)
	for !strings.HasSuffix(hdrBuf.String(), "\r\n\r\n") {
		if _, err := rawConn.Read(tmp); err != nil {
			t.Fatalf("read ws upgrade response: %v", err)
		}
		hdrBuf.Write(tmp)
	}
	if !strings.Contains(hdrBuf.String(), "101 Switching Protocols") {
		t.Fatalf("unexpected ws upgrade: %q", hdrBuf.String())
	}

	// Accumulate server WS payloads into a buffered stream for protocol.ReadAMQPFrame / ReadAMQPProtocolHeader.
	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		for {
			var hdr [2]byte
			if _, err := io.ReadFull(rawConn, hdr[:]); err != nil {
				return
			}
			length := uint64(hdr[1] & 0x7f)
			switch length {
			case 126:
				var ext [2]byte
				if _, err := io.ReadFull(rawConn, ext[:]); err != nil {
					return
				}
				length = uint64(binary.BigEndian.Uint16(ext[:]))
			case 127:
				var ext [8]byte
				if _, err := io.ReadFull(rawConn, ext[:]); err != nil {
					return
				}
				length = binary.BigEndian.Uint64(ext[:])
			}
			pay := make([]byte, length)
			if length > 0 {
				if _, err := io.ReadFull(rawConn, pay); err != nil {
					return
				}
			}
			if _, err := pw.Write(pay); err != nil {
				return
			}
		}
	}()

	// 1. Stream SASL header + SASL_INIT + AMQP bare header in 1-byte WS continuation frames!
	sendMasked1ByteWSFragments(t, rawConn, protocol.AMQPHeaderSASL[:])
	gotSASL, err := protocol.ReadAMQPProtocolHeader(pr)
	if err != nil || gotSASL != protocol.AMQPHeaderSASL {
		t.Fatalf("gotSASL=%v err=%v", gotSASL, err)
	}
	if _, err := protocol.ReadAMQPFrame(pr, 0); err != nil { // SASL_MECHANISMS
		t.Fatal(err)
	}

	saslInit, _ := amqp.EncodeFrame(amqp.DescSASLInit, []any{amqp.Symbol("ANONYMOUS"), []byte{}}, 0, nil, protocol.AMQPFrameTypeSASL)
	sendMasked1ByteWSFragments(t, rawConn, saslInit)
	if _, err := protocol.ReadAMQPFrame(pr, 0); err != nil { // SASL_OUTCOME
		t.Fatal(err)
	}

	sendMasked1ByteWSFragments(t, rawConn, protocol.AMQPHeaderBare[:])
	gotBare, err := protocol.ReadAMQPProtocolHeader(pr)
	if err != nil || gotBare != protocol.AMQPHeaderBare {
		t.Fatalf("gotBare=%v err=%v", gotBare, err)
	}

	// 2. OPEN + BEGIN + $cbs + sender ATTACH + TRANSFER in 1-byte WS continuation frames!
	openB, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"ws-1b", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, openB)
	if _, err := protocol.ReadAMQPFrame(pr, 0); err != nil {
		t.Fatal(err)
	}

	beginB, _ := amqp.EncodeFrame(amqp.DescBegin, []any{nil, amqp.UInt(0), amqp.UInt(100), amqp.UInt(100)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, beginB)
	if _, err := protocol.ReadAMQPFrame(pr, 0); err != nil {
		t.Fatal(err)
	}

	cbsTx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, cbsTx)
	_, _ = protocol.ReadAMQPFrame(pr, 0) // attach
	_, _ = protocol.ReadAMQPFrame(pr, 0) // flow

	cbsRx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, cbsRx)
	_, _ = protocol.ReadAMQPFrame(pr, 0) // attach

	cbsBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-ws", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": "put-token",
			"type":      "jwt",
			"name":      "orders",
		}},
		{Descriptor: amqp.DescAmqpValue, Value: makeTestAMQPJWT(t, "ws-1byte@contoso.com")},
	})
	cbsXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false}, 0, cbsBody, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, cbsXfer)
	_, _ = protocol.ReadAMQPFrame(pr, 0) // disp
	cbsResp, err := protocol.ReadAMQPFrame(pr, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, cbsPay, _ := amqp.DecodePerformative(cbsResp)
	cbsSecs, _ := amqp.DecodeMessageSections(cbsPay)
	if code := cbsSecs[amqp.DescApplicationProperties].(map[string]any)["status-code"]; code != int32(202) {
		t.Fatalf("ws 1-byte $cbs status=%v, want 202", code)
	}

	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-ws", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, txAtt)
	_, _ = protocol.ReadAMQPFrame(pr, 0) // attach
	_, _ = protocol.ReadAMQPFrame(pr, 0) // flow

	msgBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"ws-1byte-msg"}},
		{Descriptor: amqp.DescData, Value: []byte("ws-1byte-frag-ok")},
	})
	xfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(2), amqp.UInt(1), []byte{2}, amqp.UInt(0), false}, 0, msgBody, protocol.AMQPFrameTypeAMQP)
	sendMasked1ByteWSFragments(t, rawConn, xfer)
	dispF, err := protocol.ReadAMQPFrame(pr, 0)
	if err != nil {
		t.Fatal(err)
	}
	dDesc, dFields, _, _ := amqp.DecodePerformative(dispF)
	if dDesc != amqp.DescDisposition || dFields[4].(amqp.Described).Descriptor != amqp.DescAccepted {
		t.Fatalf("expected Accepted disposition, got desc=0x%x fields=%v", dDesc, dFields)
	}

	got, err := svc.ReceivePeekLock(context.Background(), "orders", 1, "", time.Second, "ws-verify")
	if err != nil || len(got) != 1 || string(got[0].Message.Body) != "ws-1byte-frag-ok" {
		t.Fatalf("expected ws-1byte-frag-ok in orders, got=%v err=%v", got, err)
	}
	_ = svc.CompleteMessage(context.Background(), got[0].LockToken, 0)
}

func TestAMQPTCPAndWS200DisconnectRSTTorture(t *testing.T) {
	initialBaseline := captureGoroutines()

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
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatal(err)
	}
	amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), cfg.MaxSBMessageBytes)
	router := servicebus.NewRouter(svc, amqpSrv)

	tcpLn := servicebus.NewAMQPTCPListener("127.0.0.1:0", amqpSrv)
	tcpAddr, err := tcpLn.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	authMw, _ := auth.NewAuthenticator(auth.AuthenticatorConfig{Mode: auth.AuthModeWorkloadPassthrough})
	emitter, _ := audit.NewEmitter(audit.Config{})
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-servicebus-queues",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		},
		Authenticator: authMw,
		AuditEmitter:  emitter,
		ErrorHandler:  router.HandleError,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(pipeline)
	wsAddr := strings.TrimPrefix(ts.URL, "http://")

	defer func() {
		ts.Close()
		_ = tcpLn.Close()
		_ = amqpSrv.Close()
		_ = pipeline.Telemetry.Shutdown(context.Background())
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = drv.Close()
		assertNoLeakedGoroutinesSince(t, "post-shutdown", initialBaseline)
	}()

	// Pre-build a 64 KiB TRANSFER payload so 1B / 4KiB / 50% RST offsets fire mid-stream.
	openB, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"rst-cli", "localhost", amqp.UInt(1 << 20)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	beginB, _ := amqp.EncodeFrame(amqp.DescBegin, []any{nil, amqp.UInt(0), amqp.UInt(100), amqp.UInt(100)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"tx-rst", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"orders"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	bigPayload := bytes.Repeat([]byte("R"), 64*1024)
	msgSec, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"rst-msg"}},
		{Descriptor: amqp.DescData, Value: bigPayload},
	})
	xferFrame, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false,
	}, 0, msgSec, protocol.AMQPFrameTypeAMQP)

	var tcpStream bytes.Buffer
	tcpStream.Write(protocol.AMQPHeaderBare[:])
	tcpStream.Write(openB)
	tcpStream.Write(beginB)
	tcpStream.Write(txAtt)
	tcpStream.Write(xferFrame)
	tcpWire := tcpStream.Bytes()

	wrapWSBinary := func(b []byte) []byte {
		var out bytes.Buffer
		out.WriteByte(0x82)
		n := len(b)
		switch {
		case n < 126:
			out.WriteByte(0x80 | byte(n))
		case n <= 0xffff:
			out.WriteByte(0x80 | 126)
			var ext [2]byte
			binary.BigEndian.PutUint16(ext[:], uint16(n))
			out.Write(ext[:])
		default:
			out.WriteByte(0x80 | 127)
			var ext [8]byte
			binary.BigEndian.PutUint64(ext[:], uint64(n))
			out.Write(ext[:])
		}
		mask := [4]byte{0x12, 0x34, 0x56, 0x78}
		out.Write(mask[:])
		for i, v := range b {
			out.WriteByte(v ^ mask[i&3])
		}
		return out.Bytes()
	}

	wsUpgradeReq := []byte("GET /$servicebus/websocket HTTP/1.1\r\n" +
		"Host: " + wsAddr + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Protocol: AMQPWSB10\r\n\r\n")

	var wsAmqpBody bytes.Buffer
	wsAmqpBody.Write(wrapWSBinary(protocol.AMQPHeaderBare[:]))
	wsAmqpBody.Write(wrapWSBinary(openB))
	wsAmqpBody.Write(wrapWSBinary(beginB))
	wsAmqpBody.Write(wrapWSBinary(txAtt))
	wsAmqpBody.Write(wrapWSBinary(xferFrame))
	wsPayloadBytes := wsAmqpBody.Bytes()

	// Warm up one clean connection so one-time caches/metrics settle before HeapAlloc snapshot.
	if c, err := net.DialTimeout("tcp", tcpAddr, 2*time.Second); err == nil {
		_, _ = c.Write(protocol.AMQPHeaderBare[:])
		_, _ = protocol.ReadAMQPProtocolHeader(c)
		_ = c.Close()
	}
	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	runtime.GC()

	serverSteadyBaseline := captureGoroutines()
	var beforeMem, afterMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)

	const totalConns = 200
	var wg sync.WaitGroup
	wg.Add(totalConns)
	for i := 0; i < totalConns; i++ {
		go func(idx int) {
			defer wg.Done()
			mode := idx % 3 // 0: 1B, 1: 4KiB, 2: 50%
			if idx%2 == 0 {
				// Raw AMQP TCP RST
				conn, err := net.DialTimeout("tcp", tcpAddr, 3*time.Second)
				if err != nil {
					t.Errorf("tcp dial %d: %v", idx, err)
					return
				}
				var cutoff int
				switch mode {
				case 0:
					cutoff = 1
				case 1:
					cutoff = 4096
				default:
					cutoff = len(tcpWire) / 2
				}
				if cutoff > len(tcpWire) {
					cutoff = len(tcpWire)
				}
				_, _ = conn.Write(tcpWire[:cutoff])
				if tc, ok := conn.(*net.TCPConn); ok {
					_ = tc.SetLinger(0)
				}
				_ = conn.Close()
			} else {
				// WS-AMQP TCP RST
				conn, err := net.DialTimeout("tcp", wsAddr, 3*time.Second)
				if err != nil {
					t.Errorf("ws dial %d: %v", idx, err)
					return
				}
				if mode == 0 {
					// 1B after upgrade or 1B inside WS frame
					_, _ = conn.Write(wsUpgradeReq)
					buf := make([]byte, 512)
					_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
					_, _ = conn.Read(buf)
					_, _ = conn.Write(wsPayloadBytes[:1])
				} else {
					_, _ = conn.Write(wsUpgradeReq)
					buf := make([]byte, 512)
					_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
					_, _ = conn.Read(buf)
					cutoff := 4096
					if mode == 2 {
						cutoff = len(wsPayloadBytes) / 2
					}
					if cutoff > len(wsPayloadBytes) {
						cutoff = len(wsPayloadBytes)
					}
					_, _ = conn.Write(wsPayloadBytes[:cutoff])
				}
				if tc, ok := conn.(*net.TCPConn); ok {
					_ = tc.SetLinger(0)
				}
				_ = conn.Close()
			}
		}(i)
	}
	wg.Wait()

	// Within 2s + runtime.GC(): 0 leaked goroutines and < 16 MiB HeapAlloc delta.
	time.Sleep(2 * time.Second)
	runtime.GC()
	runtime.GC()

	assertNoLeakedGoroutinesSince(t, "post-200-rst-steady-state", serverSteadyBaseline)

	runtime.ReadMemStats(&afterMem)
	heapDelta := int64(afterMem.HeapAlloc) - int64(beforeMem.HeapAlloc)
	if heapDelta >= 16<<20 {
		t.Fatalf("AMQP 200-RST HeapAlloc delta = %d bytes (>= 16 MiB)", heapDelta)
	}
	_ = errors.New("")
}
