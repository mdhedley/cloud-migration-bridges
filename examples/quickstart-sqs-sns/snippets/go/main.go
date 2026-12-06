package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type sqsMessage struct {
	MessageID     string `json:"MessageId"`
	ReceiptHandle string `json:"ReceiptHandle"`
	Body          string `json:"Body"`
}

func sqsJSON(client *http.Client, endpoint, op string, payload any, out any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(endpoint, "/")+"/", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS."+op)

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SQS %s HTTP %d: %s", op, resp.StatusCode, string(body))
	}
	if out != nil && len(body) > 0 {
		return json.Unmarshal(body, out)
	}
	return nil
}

func snsPublish(client *http.Client, endpoint, topicARN, msg, eventType string) (string, error) {
	vals := url.Values{}
	vals.Set("Action", "Publish")
	vals.Set("Version", "2010-03-31")
	vals.Set("TopicArn", topicARN)
	vals.Set("Message", msg)
	vals.Set("MessageAttributes.entry.1.Name", "event_type")
	vals.Set("MessageAttributes.entry.1.Value.DataType", "String")
	vals.Set("MessageAttributes.entry.1.Value.StringValue", eventType)

	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(endpoint, "/")+"/", strings.NewReader(vals.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("SNS Publish HTTP %d: %s", resp.StatusCode, string(body))
	}
	var parsed struct {
		Result struct {
			MessageID string `xml:"MessageId"`
		} `xml:"PublishResult"`
	}
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return "", err
	}
	if strings.TrimSpace(parsed.Result.MessageID) == "" {
		return "", fmt.Errorf("missing MessageId in SNS response: %s", string(body))
	}
	return parsed.Result.MessageID, nil
}

func receiveMatching(client *http.Client, endpoint, queueURL, needle string) (sqsMessage, error) {
	for range 10 {
		var res struct {
			Messages []sqsMessage `json:"Messages"`
		}
		err := sqsJSON(client, endpoint, "ReceiveMessage", map[string]any{
			"QueueUrl":              queueURL,
			"MaxNumberOfMessages":   10,
			"WaitTimeSeconds":       1,
			"MessageAttributeNames": []string{"All"},
		}, &res)
		if err != nil {
			return sqsMessage{}, err
		}
		for _, m := range res.Messages {
			if strings.Contains(m.Body, needle) {
				return m, nil
			}
		}
	}
	return sqsMessage{}, fmt.Errorf("timed out waiting for message containing %q", needle)
}

func main() {
	endpoint := os.Getenv("AWS_ENDPOINT_URL_SQS")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8083"
	}
	runID := os.Getenv("QUICKSTART_RUN_ID")
	if runID == "" {
		runID = fmt.Sprintf("go-%d", time.Now().UnixNano())
	}

	client := &http.Client{Timeout: 15 * time.Second}

	var qRes struct {
		QueueURL string `json:"QueueUrl"`
	}
	if err := sqsJSON(client, endpoint, "GetQueueUrl", map[string]string{"QueueName": "orders"}, &qRes); err != nil {
		panic(err)
	}
	if !strings.HasSuffix(qRes.QueueURL, "/orders") {
		panic(fmt.Sprintf("unexpected QueueUrl: %q", qRes.QueueURL))
	}

	var sendRes struct {
		MessageID string `json:"MessageId"`
	}
	if err := sqsJSON(client, endpoint, "SendMessage", map[string]any{
		"QueueUrl":    qRes.QueueURL,
		"MessageBody": fmt.Sprintf(`{"run_id":%q,"source":"sqs-direct"}`, runID),
	}, &sendRes); err != nil {
		panic(err)
	}
	if sendRes.MessageID == "" {
		panic("SendMessage returned empty MessageId")
	}

	gotDirect, err := receiveMatching(client, endpoint, qRes.QueueURL, runID)
	if err != nil {
		panic(err)
	}
	if err := sqsJSON(client, endpoint, "DeleteMessage", map[string]string{
		"QueueUrl":      qRes.QueueURL,
		"ReceiptHandle": gotDirect.ReceiptHandle,
	}, nil); err != nil {
		panic(err)
	}

	fanoutMarker := runID + "-sns-fanout"
	msgID, err := snsPublish(
		client,
		endpoint,
		"arn:aws:sns:us-east-1:000000000000:order-events",
		fmt.Sprintf(`{"run_id":%q,"order":"ord-1001"}`, fanoutMarker),
		"order.created",
	)
	if err != nil {
		panic(err)
	}
	if msgID == "" {
		panic("SNS Publish returned empty MessageId")
	}

	gotFanout, err := receiveMatching(client, endpoint, qRes.QueueURL, fanoutMarker)
	if err != nil {
		panic(err)
	}
	if err := sqsJSON(client, endpoint, "DeleteMessage", map[string]string{
		"QueueUrl":      qRes.QueueURL,
		"ReceiptHandle": gotFanout.ReceiptHandle,
	}, nil); err != nil {
		panic(err)
	}

	fmt.Printf("Go SQS+SNS quickstart OK (run_id=%s, queue_url=%s)\n", runID, qRes.QueueURL)
}
