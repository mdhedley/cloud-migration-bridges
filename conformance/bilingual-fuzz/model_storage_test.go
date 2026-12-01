package bilingualfuzz_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	stage1azblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	stage2azblob "github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob"
	stage2core "github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	stage2s3adv "github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv"
	"google.golang.org/api/option"
)

const storageFuzzBucket = "bilingual-fuzz-bkt"

type shadowObject struct {
	Created    bool
	Key        string
	Body       []byte
	NativeMeta map[string]string
	S3Tags     map[string]string
	AzureMeta  map[string]string
}

func TestBilingualStorageFuzz(t *testing.T) {
	requireEmulators(t, envStorageEmulator)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Normalize STORAGE_EMULATOR_HOST so cloud.google.com/go/storage and bridges agree.
	gcsEndpoint := normalizeHTTPURL(os.Getenv(envStorageEmulator))
	_ = os.Setenv(envStorageEmulator, gcsEndpoint)

	gcsClient, err := storage.NewClient(ctx, option.WithoutAuthentication())
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	defer gcsClient.Close()

	proj := projectIDFromEnv()
	if _, err := gcsClient.Bucket(storageFuzzBucket).Attrs(ctx); err != nil {
		_ = gcsClient.Bucket(storageFuzzBucket).Create(ctx, proj, nil)
	}

	s3Bridge := startBridge(t, bridgeSpec{
		CmdName: "aws-s3-advanced",
		ExtraEnv: map[string]string{
			"E2E_S3_BUCKET": storageFuzzBucket,
		},
	})
	azBridge := startBridge(t, bridgeSpec{
		CmdName: "azure-blob-storage",
		ExtraEnv: map[string]string{
			"AZURE_STORAGE_ACCOUNT":    "devstoreaccount1",
			"E2E_AZURE_BLOB_CONTAINER": storageFuzzBucket,
		},
	})

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		t.Fatalf("awsconfig.LoadDefaultConfig: %v", err)
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(s3Bridge.Endpoint)
		o.UsePathStyle = true
	})

	azClient, err := stage1azblob.NewClientWithNoCredential(azBridge.Endpoint+"/devstoreaccount1", nil)
	if err != nil {
		t.Fatalf("stage1azblob.NewClientWithNoCredential: %v", err)
	}

	s2S3, err := stage2s3adv.NewClient(gcsClient, stage2core.WithSchemaMode(stage2core.BilingualNative))
	if err != nil {
		t.Fatalf("stage2s3adv.NewClient: %v", err)
	}
	s2Az, err := stage2azblob.NewClient(gcsClient, stage2core.WithSchemaMode(stage2core.BilingualNative))
	if err != nil {
		t.Fatalf("stage2azblob.NewClient: %v", err)
	}

	runSuffix := strconv.FormatInt(time.Now().UTC().UnixNano(), 36)

	for _, seed := range selectedSeeds() {
		rng := rand.New(rand.NewSource(seed))
		sh := &shadowObject{
			Key:        fmt.Sprintf("fuzz-%s-seed-%03d.bin", runSuffix, seed),
			NativeMeta: make(map[string]string),
			S3Tags:     make(map[string]string),
			AzureMeta:  make(map[string]string),
		}

		for step := 0; step < stepsPerSeed; step++ {
			var action string
			if !sh.Created {
				action = "Stage3_PutNative"
			} else {
				switch rng.Intn(7) {
				case 0:
					action = "Stage3_PutNative"
				case 1:
					action = "Stage3_PatchNativeMeta"
				case 2:
					action = "Stage1_S3PutObjectTagging"
				case 3:
					action = "Stage1_AzureSetMetadata"
				case 4:
					action = "Stage1_CrossStageRead"
				case 5:
					action = "Stage2_PutAndVerify"
				case 6:
					action = "StaleConcurrencyCheck"
				}
			}

			trace := fmt.Sprintf("-seed=%d step=%d action=%s key=%s", seed, step, action, sh.Key)

			switch action {
			case "Stage3_PutNative":
				body := randomBytes(rng, 64+rng.Intn(512))
				nativeMeta := map[string]string{
					"native_owner":    fmt.Sprintf("svc-%d", rng.Intn(20)),
					"native_pipeline": fmt.Sprintf("pipe-%d", step),
				}
				if err := writeNativeGCSObject(ctx, gcsClient, storageFuzzBucket, sh.Key, body, nativeMeta); err != nil {
					t.Fatalf("[%s] Stage3_PutNative: %v", trace, err)
				}
				sh.Created = true
				sh.Body = body
				sh.NativeMeta = nativeMeta
				sh.S3Tags = make(map[string]string)
				sh.AzureMeta = make(map[string]string)

			case "Stage3_PatchNativeMeta":
				nextMeta := map[string]string{
					"native_owner":    fmt.Sprintf("svc-%d", rng.Intn(20)),
					"native_pipeline": fmt.Sprintf("patch-%d", step),
				}
				if _, err := gcsClient.Bucket(storageFuzzBucket).Object(sh.Key).Update(ctx, storage.ObjectAttrsToUpdate{
					Metadata: nextMeta,
				}); err != nil {
					t.Fatalf("[%s] Stage3_PatchNativeMeta: %v", trace, err)
				}
				for k, v := range nextMeta {
					sh.NativeMeta[k] = v
				}

			case "Stage1_S3PutObjectTagging":
				tags := map[string]string{
					"env":  fmt.Sprintf("e%d", rng.Intn(5)),
					"tier": fmt.Sprintf("t%d", step),
				}
				tagSet := make([]s3types.Tag, 0, len(tags))
				for k, v := range tags {
					tagSet = append(tagSet, s3types.Tag{Key: aws.String(k), Value: aws.String(v)})
				}
				if _, err := s3Client.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
					Bucket:  aws.String(storageFuzzBucket),
					Key:     aws.String(sh.Key),
					Tagging: &s3types.Tagging{TagSet: tagSet},
				}); err != nil {
					t.Fatalf("[%s] Stage1_S3PutObjectTagging: %v", trace, err)
				}
				sh.S3Tags = tags

			case "Stage1_AzureSetMetadata":
				azMeta := map[string]string{
					"az_region": fmt.Sprintf("r%d", rng.Intn(4)),
					"az_step":   strconv.Itoa(step),
				}
				azPtrs := make(map[string]*string, len(azMeta))
				for k, v := range azMeta {
					val := v
					azPtrs[k] = &val
				}
				blobClient := azClient.ServiceClient().NewContainerClient(storageFuzzBucket).NewBlobClient(sh.Key)
				if _, err := blobClient.SetMetadata(ctx, azPtrs, nil); err != nil {
					t.Fatalf("[%s] Stage1_AzureSetMetadata: %v", trace, err)
				}
				for k, v := range azMeta {
					sh.AzureMeta[k] = v
				}

			case "Stage1_CrossStageRead":
				// S3 GetObject + GetObjectTagging
				s3Got, err := s3Client.GetObject(ctx, &s3.GetObjectInput{
					Bucket: aws.String(storageFuzzBucket),
					Key:    aws.String(sh.Key),
				})
				if err != nil {
					t.Fatalf("[%s] S3 GetObject: %v", trace, err)
				}
				s3Body, err := io.ReadAll(s3Got.Body)
				_ = s3Got.Body.Close()
				if err != nil || !bytes.Equal(s3Body, sh.Body) {
					t.Fatalf("[%s] S3 body mismatch (err=%v, sha got=%x want=%x)", trace, err, sha256.Sum256(s3Body), sha256.Sum256(sh.Body))
				}

				tagOut, err := s3Client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
					Bucket: aws.String(storageFuzzBucket),
					Key:    aws.String(sh.Key),
				})
				if err != nil {
					t.Fatalf("[%s] S3 GetObjectTagging: %v", trace, err)
				}
				gotTags := make(map[string]string, len(tagOut.TagSet))
				for _, tg := range tagOut.TagSet {
					gotTags[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
				}
				for k, v := range sh.S3Tags {
					if gotTags[k] != v {
						t.Fatalf("[%s] S3 tag %q mismatch: got %q, want %q", trace, k, gotTags[k], v)
					}
				}

				// Azure DownloadStream + GetProperties
				dlResp, err := azClient.DownloadStream(ctx, storageFuzzBucket, sh.Key, nil)
				if err != nil {
					t.Fatalf("[%s] Azure DownloadStream: %v", trace, err)
				}
				azBody, err := io.ReadAll(dlResp.Body)
				_ = dlResp.Body.Close()
				if err != nil || !bytes.Equal(azBody, sh.Body) {
					t.Fatalf("[%s] Azure body mismatch (err=%v)", trace, err)
				}

			case "Stage2_PutAndVerify":
				body := randomBytes(rng, 64+rng.Intn(512))
				if rng.Intn(2) == 0 {
					if _, err := s2S3.PutObject(ctx, storageFuzzBucket, sh.Key, body, "application/octet-stream"); err != nil {
						t.Fatalf("[%s] Stage2 s3adv.PutObject: %v", trace, err)
					}
				} else {
					if _, _, err := s2Az.UploadBlockBlob(ctx, storageFuzzBucket, sh.Key, body, "application/octet-stream"); err != nil {
						t.Fatalf("[%s] Stage2 azblob.UploadBlockBlob: %v", trace, err)
					}
				}
				sh.Body = body
				sh.NativeMeta = make(map[string]string)
				sh.S3Tags = make(map[string]string)
				sh.AzureMeta = make(map[string]string)

			case "StaleConcurrencyCheck":
				// Capture ETags in Stage 1 S3 and Azure Blob
				s3Head, err := s3Client.HeadObject(ctx, &s3.HeadObjectInput{
					Bucket: aws.String(storageFuzzBucket),
					Key:    aws.String(sh.Key),
				})
				if err != nil {
					t.Fatalf("[%s] S3 HeadObject: %v", trace, err)
				}
				capturedS3ETag := aws.ToString(s3Head.ETag)

				blobClient := azClient.ServiceClient().NewContainerClient(storageFuzzBucket).NewBlobClient(sh.Key)
				azProps, err := blobClient.GetProperties(ctx, nil)
				if err != nil {
					t.Fatalf("[%s] Azure GetProperties: %v", trace, err)
				}
				if azProps.ETag == nil {
					t.Fatalf("[%s] Azure GetProperties returned nil ETag", trace)
				}
				capturedAzETag := *azProps.ETag

				// Stage 3 GCS mutates the object (new content -> new MD5 and new Generation)
				newBody := randomBytes(rng, 96+rng.Intn(256))
				if bytes.Equal(newBody, sh.Body) {
					newBody = append(newBody, 0x42)
				}
				nextNative := map[string]string{
					"native_owner":    "stage3-race",
					"native_pipeline": fmt.Sprintf("race-%d", step),
				}
				if err := writeNativeGCSObject(ctx, gcsClient, storageFuzzBucket, sh.Key, newBody, nextNative); err != nil {
					t.Fatalf("[%s] Stage3 GCS overwrite in StaleConcurrencyCheck: %v", trace, err)
				}
				sh.Body = newBody
				sh.NativeMeta = nextNative
				sh.S3Tags = make(map[string]string)
				sh.AzureMeta = make(map[string]string)

				// B-3a: Replay stale S3 PutObject with captured IfMatch ETag -> MUST fail 412
				_, s3Err := s3Client.PutObject(ctx, &s3.PutObjectInput{
					Bucket:  aws.String(storageFuzzBucket),
					Key:     aws.String(sh.Key),
					Body:    bytes.NewReader([]byte("stale-s3-write")),
					IfMatch: aws.String(capturedS3ETag),
				})
				if !isHTTPStatusOrPrecondition(s3Err, http.StatusPreconditionFailed) {
					t.Fatalf("[%s] B-3 stale S3 PutObject(IfMatch=%s) MUST fail with 412 PreconditionFailed, got: %v", trace, capturedS3ETag, s3Err)
				}

				// B-3b: Replay stale Azure SetMetadata (PUT ?comp=metadata) with captured IfMatch ETag -> MUST fail 412
				staleMeta := map[string]*string{"az_stale": aws.String("1")}
				_, azMetaErr := blobClient.SetMetadata(ctx, staleMeta, &blob.SetMetadataOptions{
					AccessConditions: &blob.AccessConditions{
						ModifiedAccessConditions: &blob.ModifiedAccessConditions{
							IfMatch: &capturedAzETag,
						},
					},
				})
				if !isAzurePreconditionFailed(azMetaErr) {
					t.Fatalf("[%s] B-3 stale Azure SetMetadata(If-Match=%s) MUST fail with 412 PreconditionFailed, got: %v", trace, capturedAzETag, azMetaErr)
				}

				// B-3c: Replay stale Azure PutBlob (UploadBuffer) with captured IfMatch ETag -> MUST fail 412
				_, azPutErr := azClient.UploadBuffer(ctx, storageFuzzBucket, sh.Key, []byte("stale-az-write"), &stage1azblob.UploadBufferOptions{
					AccessConditions: &blob.AccessConditions{
						ModifiedAccessConditions: &blob.ModifiedAccessConditions{
							IfMatch: &capturedAzETag,
						},
					},
				})
				if !isAzurePreconditionFailed(azPutErr) {
					t.Fatalf("[%s] B-3 stale Azure PutBlob(If-Match=%s) MUST fail with 412 PreconditionFailed, got: %v", trace, capturedAzETag, azPutErr)
				}
			}

			// Mandatory B-4 native metadata & content verification in GCS after EVERY step.
			verifyStorageNativeInvariants(t, ctx, trace, gcsClient, storageFuzzBucket, sh)
		}
	}
}

func writeNativeGCSObject(ctx context.Context, client *storage.Client, bucket, key string, body []byte, meta map[string]string) error {
	w := client.Bucket(bucket).Object(key).NewWriter(ctx)
	w.ContentType = "application/octet-stream"
	if len(meta) > 0 {
		cp := make(map[string]string, len(meta))
		for k, v := range meta {
			cp[k] = v
		}
		w.Metadata = cp
	}
	if _, err := w.Write(body); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

func verifyStorageNativeInvariants(t *testing.T, ctx context.Context, trace string, client *storage.Client, bucket string, sh *shadowObject) {
	t.Helper()
	obj := client.Bucket(bucket).Object(sh.Key)
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		t.Fatalf("[%s] native GCS Attrs failed: %v", trace, err)
	}
	// B-4: custom native GCS Metadata keys outside reserved bridge prefixes must remain intact.
	for k, want := range sh.NativeMeta {
		got, ok := attrs.Metadata[k]
		if !ok || got != want {
			t.Fatalf("[%s] B-4 native GCS Metadata[%q] clobbered/mismatch: got %q (present=%v), want %q (all=%v)", trace, k, got, ok, want, attrs.Metadata)
		}
	}
	// Verify S3 tags encoded in _bridge_tag_* were not clobbered by Azure or Stage 3 metadata patches.
	for k, want := range sh.S3Tags {
		got, ok := attrs.Metadata["_bridge_tag_"+k]
		if !ok || got != want {
			t.Fatalf("[%s] B-4 S3 tag _bridge_tag_%s clobbered: got %q (present=%v), want %q", trace, k, got, ok, want)
		}
	}
	r, err := obj.NewReader(ctx)
	if err != nil {
		t.Fatalf("[%s] native GCS NewReader failed: %v", trace, err)
	}
	gotBody, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatalf("[%s] native GCS read body failed: %v", trace, err)
	}
	if !bytes.Equal(gotBody, sh.Body) {
		t.Fatalf("[%s] native GCS body mismatch: got %d bytes, want %d bytes", trace, len(gotBody), len(sh.Body))
	}
}

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Intn(256))
	}
	return b
}

func isHTTPStatusOrPrecondition(err error, wantStatus int) bool {
	if err == nil {
		return false
	}
	var respErr interface{ HTTPStatusCode() int }
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == wantStatus {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed" {
		return true
	}
	return strings.Contains(err.Error(), "412") || strings.Contains(err.Error(), "PreconditionFailed")
}

func isAzurePreconditionFailed(err error) bool {
	if err == nil {
		return false
	}
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) && respErr.StatusCode == http.StatusPreconditionFailed {
		return true
	}
	return strings.Contains(err.Error(), "412") || strings.Contains(err.Error(), "PreconditionNotMet") || strings.Contains(err.Error(), "ConditionNotMet")
}

// Compile-time guard verifying azcore.ETag import is used.
var _ azcore.ETag
