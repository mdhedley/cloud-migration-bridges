package amqp_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestEventHubsAMQPMultiFrame512KiBAndCancelUnblock(t *testing.T) {
	cfg := eventhubs.Config{
		BridgeName:      "azure-eventhubs",
		GCPProjectID:    "test-proj",
		GCPRegion:       "us-central1",
		AuthMode:        auth.AuthModeWorkloadPassthrough,
		MaxMessageBytes: 1 << 20,
		SeedHubs:        eventhubs.DefaultE2ESeedTopology(4),
	}
	backend := eventhubs.NewMemoryDriver(cfg, nil)
	defer backend.Close()
	svc, err := eventhubs.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	srv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), cfg.MaxMessageBytes)
	defer srv.Close()

	cConn, sConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	serveErrCh := make(chan error, 1)
	go func() {
		defer wg.Done()
		serveErrCh <- srv.ServeConn(ctx, sConn)
	}()
	defer func() {
		cancel()
		_ = cConn.Close()
		wg.Wait()
	}()

	openAMQPSession(t, cConn)
	_ = cConn.SetDeadline(time.Now().Add(5 * time.Second))

	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"eh-tx-512k", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"e2e-eh/Partitions/0"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	if _, err := cConn.Write(txAtt); err != nil {
		t.Fatal(err)
	}
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	// 1. 512 KiB payload split across 32 TRANSFER frames (more=true on 0..30, more=false on 31, max-frame-size=16384).
	const maxFrameSize = 16384
	const numFrames = 32
	body := make([]byte, 512*1024-2048)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(body)

	msgBytes, err := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"eh-512k"}},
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
		more := i < numFrames-1
		var fields []any
		if i == 0 {
			fields = []any{amqp.UInt(0), amqp.UInt(7), []byte{7}, amqp.UInt(0), false, more}
		} else {
			fields = []any{amqp.UInt(0), nil, nil, nil, nil, more}
		}
		xf, err := amqp.EncodeFrame(amqp.DescTransfer, fields, 0, msgBytes[start:end], protocol.AMQPFrameTypeAMQP)
		if err != nil {
			t.Fatal(err)
		}
		if len(xf) > maxFrameSize {
			t.Fatalf("frame %d len=%d exceeds max-frame-size=%d", i, len(xf), maxFrameSize)
		}
		if _, err := cConn.Write(xf); err != nil {
			t.Fatal(err)
		}
	}

	disp, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("read disposition: %v", err)
	}
	dDesc, dFields, _, _ := amqp.DecodePerformative(disp)
	if dDesc != amqp.DescDisposition || dFields[1] != uint32(7) {
		t.Fatalf("expected DISPOSITION for frame-0 delivery-id 7, got desc=0x%x fields=%v", dDesc, dFields)
	}
	if st, ok := dFields[4].(amqp.Described); !ok || st.Descriptor != amqp.DescAccepted {
		t.Fatalf("expected Accepted disposition, got %#v", dFields[4])
	}

	// Receive via AMQP receiver and verify SHA-256 lossless reassembly.
	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"eh-rx-512k", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"e2e-eh/ConsumerGroups/$Default/Partitions/0"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(rxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	flowRx, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(1), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(flowRx)
	rxFrame, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("read delivered 512k message: %v", err)
	}
	_, _, xPay, _ := amqp.DecodePerformative(rxFrame)
	xSecs, err := amqp.DecodeMessageSections(xPay)
	if err != nil {
		t.Fatal(err)
	}
	gotBody, _ := xSecs[amqp.DescData].([]byte)
	if sha256.Sum256(gotBody) != wantSum {
		t.Fatalf("Event Hubs 512 KiB reassembled SHA-256 mismatch (len=%d vs %d)", len(gotBody), len(body))
	}

	// 2. Detach mid-transfer resets partial buffer cleanly.
	partFrame, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(0), amqp.UInt(8), []byte{8}, amqp.UInt(0), false, true,
	}, 0, []byte("half"), protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(partFrame)
	detFrame, _ := amqp.EncodeFrame(amqp.DescDetach, []any{amqp.UInt(0), true}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(detFrame)
	if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
		t.Fatal(err)
	}

	// 3. Oversized > 16 MiB multi-frame transfer rejected with MessageSizeExceeded.
	_ = cConn.SetDeadline(time.Now().Add(20 * time.Second))
	_, _ = cConn.Write(txAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow
	chunk1M := make([]byte, 1_000_000)
	for i := 0; i < 17; i++ {
		var f []any
		if i == 0 {
			f = []any{amqp.UInt(0), amqp.UInt(9), []byte{9}, amqp.UInt(0), false, true}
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
		t.Fatalf("expected Rejected disposition: %v", err)
	}
	_, rFields, _, _ := amqp.DecodePerformative(rejFrame)
	if !strings.Contains(fmt.Sprint(rFields), errmap.AMQPConditionMessageSizeExceeded) {
		t.Fatalf("expected MessageSizeExceeded in disposition, got %v", rFields)
	}
	detOversize, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected DETACH: %v", err)
	}
	if _, doFields, _, _ := amqp.DecodePerformative(detOversize); !strings.Contains(fmt.Sprint(doFields), errmap.AMQPConditionMessageSizeExceeded) {
		t.Fatalf("expected MessageSizeExceeded in DETACH, got %v", doFields)
	}

	// 4. Context cancellation must immediately unblock ServeConn even while cConn stays open!
	cancel()
	select {
	case <-serveErrCh:
	case <-time.After(1 * time.Second):
		t.Fatal("ServeConn did not unblock promptly after ctx cancellation")
	}
}
