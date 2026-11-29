package serverless

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"sync"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
)

// ClientOptions configures a Stage 2 Serverless Client wrapping TNative.
type ClientOptions[TNative any] struct {
	NativeClient    TNative
	ProjectID       string
	Region          string
	AWSRegion       string
	AWSAccountID    string
	FunctionName    string
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	OnClose         func() error
}

// Client is the Stage 2 serverless wrapper embedding *core.BridgeClient[TNative]
// with .Native() escape hatch and scoped audit actor propagation.
type Client[TNative any] struct {
	*core.BridgeClient[TNative]
	projectID    string
	region       string
	awsRegion    string
	awsAccountID string
	functionName string
	ownsClose    bool
	onClose      func() error
	closeOnce    sync.Once
	closeErr     error
}

// NewClient constructs a Client wrapping opts.NativeClient.
func NewClient[TNative any](opts ClientOptions[TNative]) (*Client[TNative], error) {
	proj := opts.ProjectID
	if proj == "" {
		proj = "gcp-migration-bridges"
	}
	reg := opts.Region
	if reg == "" {
		reg = "us-central1"
	}
	awsReg := opts.AWSRegion
	if awsReg == "" {
		awsReg = "us-east-1"
	}
	awsAcct := opts.AWSAccountID
	if awsAcct == "" {
		awsAcct = "000000000000"
	}
	fn := opts.FunctionName
	if fn == "" {
		fn = "serverless-runtime-shims"
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(opts.NativeClient, coreOpts...)
	if err != nil {
		return nil, err
	}
	return &Client[TNative]{
		BridgeClient: bc,
		projectID:    proj,
		region:       reg,
		awsRegion:    awsReg,
		awsAccountID: awsAcct,
		functionName: fn,
		ownsClose:    true,
		onClose:      opts.OnClose,
	}, nil
}

// ForAuditActor returns an immutable view sharing Native() with actor pinned.
func (c *Client[TNative]) ForAuditActor(actor core.AuditActor) *Client[TNative] {
	return &Client[TNative]{
		BridgeClient: c.BridgeClient.WithBoundAuditActor(actor),
		projectID:    c.projectID,
		region:       c.region,
		awsRegion:    c.awsRegion,
		awsAccountID: c.awsAccountID,
		functionName: c.functionName,
		ownsClose:    false,
	}
}

// Close idempotently invokes OnClose on parent clients (no-op on actor-scoped clones).
func (c *Client[TNative]) Close() error {
	if c == nil || !c.ownsClose {
		return nil
	}
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.closeErr = c.onClose()
		}
	})
	return c.closeErr
}

// WithAuditActor is an alias for ForAuditActor matching sibling Go SDKs.
func (c *Client[TNative]) WithAuditActor(actor core.AuditActor) *Client[TNative] {
	return c.ForAuditActor(actor)
}

func (c *Client[TNative]) ProjectID() string    { return c.projectID }
func (c *Client[TNative]) Region() string       { return c.region }
func (c *Client[TNative]) AWSRegion() string    { return c.awsRegion }
func (c *Client[TNative]) AWSAccountID() string { return c.awsAccountID }
func (c *Client[TNative]) FunctionName() string { return c.functionName }

type nativeReqKey struct{}

// WithNativeHTTPRequest attaches r to ctx for NativeHTTPRequest(ctx) escape hatch.
func WithNativeHTTPRequest(ctx context.Context, r *http.Request) context.Context {
	return context.WithValue(ctx, nativeReqKey{}, r)
}

// NativeHTTPRequest extracts the underlying *http.Request from ctx.
func NativeHTTPRequest(ctx context.Context) *http.Request {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(nativeReqKey{}).(*http.Request)
	return r
}

// NewUUID generates a RFC 4122 v4 UUID string using crypto/rand.
func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	)
}
