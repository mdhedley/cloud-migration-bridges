package sqssns

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
)

// CloudTasksClient enqueues delayed Pub/Sub publish tasks against Cloud Tasks v2
// (or mockgcp's /v2/projects/.../locations/.../queues/.../tasks endpoint).
type CloudTasksClient struct {
	baseURL   string
	projectID string
	region    string
	queueName string
	client    *http.Client
}

// NewCloudTasksClient constructs a CloudTasksClient targeting mockOrProdBase.
// If mockOrProdBase is empty, defaults to "https://cloudtasks.googleapis.com".
func NewCloudTasksClient(mockOrProdBase, projectID, region string) *CloudTasksClient {
	base := strings.TrimRight(strings.TrimSpace(mockOrProdBase), "/")
	if base == "" {
		base = "https://cloudtasks.googleapis.com"
	} else if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	return &CloudTasksClient{
		baseURL:   base,
		projectID: projectID,
		region:    region,
		queueName: "sqs-delay-dispatch",
		client: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
}

// EnqueueDelayedPublish schedules a Cloud Task targeting Pub/Sub :publish at deliverAt.
func (c *CloudTasksClient) EnqueueDelayedPublish(
	ctx context.Context,
	topicFullName string,
	data []byte,
	attrs map[string]string,
	orderingKey string,
	deliverAt time.Time,
) (string, error) {
	if c == nil {
		return "", nil
	}
	publishURL := fmt.Sprintf("https://pubsub.googleapis.com/v1/%s:publish", strings.TrimPrefix(topicFullName, "/"))
	msgPayload := map[string]any{
		"messages": []map[string]any{
			{
				"data":        base64.StdEncoding.EncodeToString(data),
				"attributes":  attrs,
				"orderingKey": orderingKey,
			},
		},
	}
	bodyBytes, err := json.Marshal(msgPayload)
	if err != nil {
		return "", err
	}

	taskReq := map[string]any{
		"task": map[string]any{
			"scheduleTime": deliverAt.UTC().Format(time.RFC3339Nano),
			"httpRequest": map[string]any{
				"httpMethod": "POST",
				"url":        publishURL,
				"headers": map[string]string{
					"Content-Type": "application/json",
				},
				"body": base64.StdEncoding.EncodeToString(bodyBytes),
			},
		},
	}
	reqBytes, err := json.Marshal(taskReq)
	if err != nil {
		return "", err
	}

	endpoint := fmt.Sprintf("%s/v2/projects/%s/locations/%s/queues/%s/tasks", c.baseURL, c.projectID, c.region, c.queueName)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("cloudtasks HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	var created struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(rawResp, &created)
	return created.Name, nil
}
