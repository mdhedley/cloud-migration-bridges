package genaibedrockaoai

import (
	"context"
	"fmt"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/genai"
)

// ClientOptions configures the Stage 2 GenAI bridge client.
type ClientOptions struct {
	ProjectID              string
	Region                 string
	ModelArmorTemplate     string
	ModelArmorEnabled      *bool
	ModelArmorScanOutput   bool
	RoutingMap             string
	ForceGeminiTranslation bool
	SchemaMode             core.SchemaMode
	BoundAuditActor        *core.AuditActor
	NativeClient           *genai.Client
	Transport              Transport
}

// Client wraps *genai.Client with Bedrock Runtime & Azure OpenAI surfaces.
type Client struct {
	*core.BridgeClient[*genai.Client]
	projectID              string
	region                 string
	modelArmorTemplate     string
	modelArmorEnabled      bool
	modelArmorScanOutput   bool
	routingMap             map[string]string
	forceGeminiTranslation bool
	transport              Transport
}

// NewClient constructs a Stage 2 GenAI bridge client with offline-safe defaults.
func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := strings.TrimSpace(opts.ProjectID)
	if proj == "" {
		proj = "e2e-project"
	}
	reg := strings.TrimSpace(opts.Region)
	if reg == "" {
		reg = "us-central1"
	}
	routing, err := ParseModelRoutingMap(opts.RoutingMap)
	if err != nil {
		return nil, err
	}

	native := opts.NativeClient
	if native == nil {
		native, err = genai.NewClient(ctx, &genai.ClientConfig{
			APIKey:  "offline-stage2-placeholder",
			Backend: genai.BackendGeminiAPI,
		})
		if err != nil {
			return nil, fmt.Errorf("genaibedrockaoai: create offline genai client: %w", err)
		}
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(native, coreOpts...)
	if err != nil {
		return nil, err
	}

	armorEnabled := true
	if opts.ModelArmorEnabled != nil {
		armorEnabled = *opts.ModelArmorEnabled
	}
	tr := opts.Transport
	if tr == nil {
		tr = NewInMemoryTransport("")
	}

	return &Client{
		BridgeClient:           bc,
		projectID:              proj,
		region:                 reg,
		modelArmorTemplate:     opts.ModelArmorTemplate,
		modelArmorEnabled:      armorEnabled,
		modelArmorScanOutput:   opts.ModelArmorScanOutput,
		routingMap:             routing,
		forceGeminiTranslation: opts.ForceGeminiTranslation,
		transport:              tr,
	}, nil
}

// Bedrock returns the AWS Bedrock Runtime Stage 2 surface sharing this client's state.
func (c *Client) Bedrock() *BedrockClient {
	return &BedrockClient{client: c}
}

// AzureOpenAI returns the Azure OpenAI Stage 2 surface sharing this client's state.
func (c *Client) AzureOpenAI() *AzureOpenAIClient {
	return &AzureOpenAIClient{client: c}
}

// ForAuditActor returns an immutable view pinned to actor.
func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient:           c.BridgeClient.WithBoundAuditActor(actor),
		projectID:              c.projectID,
		region:                 c.region,
		modelArmorTemplate:     c.modelArmorTemplate,
		modelArmorEnabled:      c.modelArmorEnabled,
		modelArmorScanOutput:   c.modelArmorScanOutput,
		routingMap:             c.routingMap,
		forceGeminiTranslation: c.forceGeminiTranslation,
		transport:              c.transport,
	}
}

// WithAuditActor aliases ForAuditActor.
func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func (c *Client) outgoingHeaders(ctx context.Context, srcOp string) map[string]string {
	audit := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	headers := map[string]string{
		"X-Bridge-Schema-Mode": string(c.SchemaMode()),
	}
	if audit.RequestReason != "" {
		headers["X-Goog-Request-Reason"] = audit.RequestReason
	}
	if actor, ok := c.EffectiveAuditActor(ctx); ok && actor.OIDCToken != "" {
		headers["Authorization"] = "Bearer " + actor.OIDCToken
	}
	return headers
}
