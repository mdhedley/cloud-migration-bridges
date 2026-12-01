//go:build nosql_multi_backend

package nosqlstore

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestSpannerAndBigtableADCBearerCredentialsWiring(t *testing.T) {
	assertADCBearerWiring(t, "spanner", gcpclient.EnvSpannerEmulator, defaultSpannerDialOptions)
	assertADCBearerWiring(t, "bigtable", gcpclient.EnvBigtableEmulator, defaultBigtableDialOptions)
}

type fakeSpannerHealthServer struct {
	spannerpb.UnimplementedSpannerServer
	mu             sync.Mutex
	delay          time.Duration
	seq            atomic.Int64
	hasDeadline    bool
	remainingUntil time.Duration
}

func (f *fakeSpannerHealthServer) CreateSession(_ context.Context, req *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	return &spannerpb.Session{
		Name:        fmt.Sprintf("%s/sessions/s-%d", req.GetDatabase(), f.seq.Add(1)),
		Multiplexed: req.GetSession().GetMultiplexed(),
	}, nil
}

func (f *fakeSpannerHealthServer) BatchCreateSessions(_ context.Context, req *spannerpb.BatchCreateSessionsRequest) (*spannerpb.BatchCreateSessionsResponse, error) {
	count := req.GetSessionCount()
	if count <= 0 {
		count = 1
	}
	sessions := make([]*spannerpb.Session, 0, count)
	for i := int32(0); i < count; i++ {
		sessions = append(sessions, &spannerpb.Session{
			Name: fmt.Sprintf("%s/sessions/s-%d", req.GetDatabase(), f.seq.Add(1)),
		})
	}
	return &spannerpb.BatchCreateSessionsResponse{Session: sessions}, nil
}

func (f *fakeSpannerHealthServer) ExecuteStreamingSql(_ *spannerpb.ExecuteSqlRequest, stream spannerpb.Spanner_ExecuteStreamingSqlServer) error {
	ctx := stream.Context()
	dl, ok := ctx.Deadline()
	f.mu.Lock()
	f.hasDeadline = ok
	if ok {
		f.remainingUntil = time.Until(dl)
	}
	delay := f.delay
	f.mu.Unlock()

	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}

	return stream.Send(&spannerpb.PartialResultSet{
		Metadata: &spannerpb.ResultSetMetadata{
			RowType: &spannerpb.StructType{
				Fields: []*spannerpb.StructType_Field{
					{Name: "", Type: &spannerpb.Type{Code: spannerpb.TypeCode_INT64}},
				},
			},
		},
		Values: []*structpb.Value{structpb.NewStringValue("1")},
		Last:   true,
	})
}

func TestSpannerLiveHealthCheckTimeoutAccommodatesColdStart(t *testing.T) {
	t.Setenv(gcpclient.EnvSpannerEmulator, "")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	fakeSrv := &fakeSpannerHealthServer{delay: 400 * time.Millisecond}
	grpcSrv := grpc.NewServer()
	spannerpb.RegisterSpannerServer(grpcSrv, fakeSrv)
	serveDone := make(chan error, 1)
	go func() { serveDone <- grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		<-serveDone
	})

	st, err := NewSpannerStore(t.Context(), SpannerConfig{
		ProjectID:  "test-proj",
		InstanceID: "test-inst",
		DatabaseID: "test-db",
		ClientOptions: []option.ClientOption{
			option.WithEndpoint(lis.Addr().String()),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		},
	})
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}
	defer st.Close()

	// 400ms > old 250ms limit must succeed under 1500ms HealthCheck timeout.
	if err := st.HealthCheck(context.Background()); err != nil {
		t.Fatalf("SpannerStore.HealthCheck(400ms RPC) failed: %v", err)
	}

	fakeSrv.mu.Lock()
	hasDL := fakeSrv.hasDeadline
	rem := fakeSrv.remainingUntil
	fakeSrv.mu.Unlock()
	if !hasDL || rem < 1*time.Second || rem > 2*time.Second {
		t.Fatalf("observed Spanner HealthCheck deadline = (has=%v, rem=%v), want [1s, 2s]", hasDL, rem)
	}

	// Exceeding the 1500ms budget must fail cleanly.
	fakeSrv.mu.Lock()
	fakeSrv.delay = 2500 * time.Millisecond
	fakeSrv.mu.Unlock()
	if err := st.HealthCheck(context.Background()); err == nil {
		t.Fatal("expected HealthCheck to fail when RPC exceeds 1500ms budget")
	}
}
