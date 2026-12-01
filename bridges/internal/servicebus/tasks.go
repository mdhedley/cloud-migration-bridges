package servicebus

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

// CloudTasksClient enqueues and cancels scheduled Pub/Sub publish tasks against
// Cloud Tasks v2 (or mockgcp's /v2/projects/.../locations/.../queues/.../tasks).
type CloudTasksClient struct {
	baseURL   string
	projectID string
	region    string
	queueName string
	client    *http.Client
}

// NewCloudTasksClient constructs a CloudTasksClient targeting mockOrProdBase.
func NewCloudTasksClient(mockOrProdBase, projectID, region, queueName string) *CloudTasksClient {
	base := strings.TrimRight(strings.TrimSpace(mockOrProdBase), "/")
	if base == "" {
		base = "https://cloudtasks.googleapis.com"
	} else if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	if strings.TrimSpace(queueName) == "" {
		queueName = "sb-scheduled"
	}
	return &CloudTasksClient{
		baseURL:   base,
		projectID: projectID,
		region:    region,
		queueName: queueName,
		client: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
}

// EnqueueScheduledPublish creates a Cloud Task named seq-<seq> scheduled for deliverAt.
func (c *CloudTasksClient) EnqueueScheduledPublish(
	ctx context.Context,
	seq int64,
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

	taskFullName := fmt.Sprintf(
		"projects/%s/locations/%s/queues/%s/tasks/seq-%d",
		c.projectID, c.region, c.queueName, seq,
	)
	taskReq := map[string]any{
		"task": map[string]any{
			"name":         taskFullName,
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
	if created.Name != "" {
		return created.Name, nil
	}
	return taskFullName, nil
}

// CancelScheduledTask deletes a scheduled Cloud Task by name or sequence number.
func (c *CloudTasksClient) CancelScheduledTask(ctx context.Context, taskName string, seq int64) (bool, error) {
	if c == nil {
		return false, nil
	}
	if taskName == "" {
		taskName = fmt.Sprintf(
			"projects/%s/locations/%s/queues/%s/tasks/seq-%d",
			c.projectID, c.region, c.queueName, seq,
		)
	}
	endpoint := fmt.Sprintf("%s/v2/%s", c.baseURL, strings.TrimPrefix(taskName, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return false, err
	}
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("cloudtasks delete HTTP %d", resp.StatusCode)
	}
	return true, nil
}
