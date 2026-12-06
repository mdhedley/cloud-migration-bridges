package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func doRequest(client *http.Client, method, url string, body []byte, headers map[string]string) (int, http.Header, []byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return 0, nil, nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, raw, nil
}

func main() {
	endpoint := strings.TrimRight(os.Getenv("AWS_ENDPOINT_URL_S3"), "/")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8090"
	}
	runID := os.Getenv("QUICKSTART_RUN_ID")
	if runID == "" {
		runID = fmt.Sprintf("go-%d", time.Now().UnixNano())
	}

	bucket := "test-bucket"
	key := fmt.Sprintf("quickstart/%s/hello.txt", runID)
	payload := []byte("hello-s3-to-gcs-" + runID)

	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc32.ChecksumIEEE(payload))
	crcB64 := base64.StdEncoding.EncodeToString(crcBuf[:])

	client := &http.Client{Timeout: 15 * time.Second}
	objURL := fmt.Sprintf("%s/%s/%s", endpoint, bucket, key)

	st, putHdrs, putBody, err := doRequest(client, http.MethodPut, objURL, payload, map[string]string{
		"Content-Type":                 "text/plain",
		"x-amz-sdk-checksum-algorithm": "CRC32",
		"x-amz-checksum-crc32":         crcB64,
	})
	if err != nil {
		panic(err)
	}
	if (st != http.StatusOK && st != http.StatusCreated) || putHdrs.Get("ETag") == "" {
		panic(fmt.Sprintf("PutObject failed: status=%d body=%s", st, string(putBody)))
	}

	st, headHdrs, _, err := doRequest(client, http.MethodHead, objURL, nil, map[string]string{
		"x-amz-checksum-mode": "ENABLED",
	})
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK || headHdrs.Get("x-amz-checksum-crc32") != crcB64 {
		panic(fmt.Sprintf("HeadObject checksum mismatch: status=%d got=%q want=%q", st, headHdrs.Get("x-amz-checksum-crc32"), crcB64))
	}

	st, getHdrs, gotBody, err := doRequest(client, http.MethodGet, objURL, nil, map[string]string{
		"x-amz-checksum-mode": "ENABLED",
	})
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK || !bytes.Equal(gotBody, payload) || getHdrs.Get("x-amz-checksum-crc32") != crcB64 {
		panic(fmt.Sprintf("GetObject mismatch: status=%d body=%q", st, string(gotBody)))
	}

	taggingXML := []byte(`<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>env</Key><Value>quickstart</Value></Tag></TagSet></Tagging>`)
	st, _, tagPutBody, err := doRequest(client, http.MethodPut, objURL+"?tagging", taggingXML, map[string]string{
		"Content-Type": "application/xml",
	})
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK && st != http.StatusNoContent {
		panic(fmt.Sprintf("PutObjectTagging failed: status=%d body=%s", st, string(tagPutBody)))
	}

	st, _, tagGetBody, err := doRequest(client, http.MethodGet, objURL+"?tagging", nil, nil)
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK || !bytes.Contains(tagGetBody, []byte("<Key>env</Key>")) {
		panic(fmt.Sprintf("GetObjectTagging mismatch: status=%d body=%s", st, string(tagGetBody)))
	}

	st, _, listBody, err := doRequest(client, http.MethodGet, fmt.Sprintf("%s/%s?list-type=2&prefix=quickstart/%s/", endpoint, bucket, runID), nil, nil)
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK {
		panic(fmt.Sprintf("ListObjectsV2 failed: status=%d body=%s", st, string(listBody)))
	}
	var listRes struct {
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
	}
	if err := xml.Unmarshal(listBody, &listRes); err != nil {
		panic(err)
	}
	found := false
	for _, c := range listRes.Contents {
		if c.Key == key {
			found = true
			break
		}
	}
	if !found {
		panic(fmt.Sprintf("ListObjectsV2 missing key %q in %+v", key, listRes.Contents))
	}

	st, _, _, err = doRequest(client, http.MethodDelete, objURL, nil, nil)
	if err != nil {
		panic(err)
	}
	if st != http.StatusOK && st != http.StatusNoContent {
		panic(fmt.Sprintf("DeleteObject failed: status=%d", st))
	}

	fmt.Printf("Go S3 Advanced quickstart OK (run_id=%s, key=%s, crc32=%s)\n", runID, key, crcB64)
}
