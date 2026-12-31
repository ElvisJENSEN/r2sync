package r2

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/state"
)

type staticAnalytics struct {
	calls  atomic.Int32
	result AccountAnalytics
	err    error
}

func (s *staticAnalytics) FetchMonthlyUsage(ctx context.Context, accountID, apiToken, bucketName string, now time.Time) (AccountAnalytics, error) {
	s.calls.Add(1)
	if err := ctx.Err(); err != nil {
		return AccountAnalytics{}, err
	}
	if s.err != nil {
		return AccountAnalytics{}, s.err
	}
	return s.result, nil
}

type countingRawS3 struct {
	*fakeRawS3
	listObjectsCalls   atomic.Int32
	listMultipartCalls atomic.Int32
	getRangeCallsCount atomic.Int32
}

func (c *countingRawS3) ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, int64, error) {
	c.listObjectsCalls.Add(1)
	return c.fakeRawS3.ListObjects(ctx, prefix)
}

func (c *countingRawS3) ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]MultipartUploadInfo, int64, error) {
	c.listMultipartCalls.Add(1)
	return c.fakeRawS3.ListMultipartOlderThan(ctx, prefix, cutoff)
}

func (c *countingRawS3) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	c.getRangeCallsCount.Add(1)
	return c.fakeRawS3.GetRange(ctx, key, offset, length)
}

func newTestStore(t *testing.T) *state.Store {
	t.Helper()
	st, err := state.NewStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return st
}

func sampleQuotaConfig(token string) config.Config {
	return config.Config{
		Role:            config.RoleUploader,
		SyncDir:         "/tmp/sync",
		AccountID:       "acc-123456",
		AccessKeyID:     "ak-test",
		SecretAccessKey: "sk-test",
		BucketName:      "my-bucket",
		Prefix:          "sync-relay/",
		CFAPIToken:      token,
		PollIntervalSec: 60,
	}
}

type handlerRoundTripper struct {
	handler http.Handler
}

func (rt handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func newInMemoryGraphQLClient(h http.HandlerFunc) *GraphQLAnalyticsClient {
	return NewGraphQLAnalyticsClient(&http.Client{
		Transport: handlerRoundTripper{handler: h},
	}, "")
}

func TestGraphQLAnalyticsParsing(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 2, 30, 0, 0, time.UTC)

	t.Run("aggregates_operations_and_multi_bucket_storage", func(t *testing.T) {
		var gotAuthHeader, gotContentType, gotMethod, gotURL string
		var gotBody map[string]any

		client := newInMemoryGraphQLClient(func(w http.ResponseWriter, r *http.Request) {
			gotMethod = r.Method
			gotURL = r.URL.String()
			gotAuthHeader = r.Header.Get("Authorization")
			gotContentType = r.Header.Get("Content-Type")
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
			}
			_ = json.Unmarshal(raw, &gotBody)

			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"data": {
					"viewer": {
						"accounts": [
							{
								"r2OperationsAdaptiveGroups": [
									{"sum": {"requests": 120}, "dimensions": {"actionType": "PutObject"}},
									{"sum": {"requests": 3500}, "dimensions": {"actionType": "UploadPart"}},
									{"sum": {"requests": 80}, "dimensions": {"actionType": "ListObjects"}},
									{"sum": {"requests": 20}, "dimensions": {"actionType": "ListObjectsV2"}},
									{"sum": {"requests": 15}, "dimensions": {"actionType": "CreateMultipartUpload"}},
									{"sum": {"requests": 15}, "dimensions": {"actionType": "CompleteMultipartUpload"}},
									{"sum": {"requests": 4200}, "dimensions": {"actionType": "GetObject"}},
									{"sum": {"requests": 900}, "dimensions": {"actionType": "HeadObject"}},
									{"sum": {"requests": 5}, "dimensions": {"actionType": "HeadBucket"}},
									{"sum": {"requests": 3}, "dimensions": {"actionType": "GetBucketLocation"}},
									{"sum": {"requests": 999}, "dimensions": {"actionType": "DeleteObject"}},
									{"sum": {"requests": 50}, "dimensions": {"actionType": "DeleteObjects"}},
									{"sum": {"requests": 42}, "dimensions": {"actionType": "AbortMultipartUpload"}}
								],
								"r2StorageAdaptiveGroups": [
									{
										"max": {"payloadSize": 1500000000, "metadataSize": 4000},
										"dimensions": {"bucketName": "my-bucket"}
									},
									{
										"max": {"payloadSize": 2000000000, "metadataSize": 10000},
										"dimensions": {"bucketName": "other-bucket"}
									},
									{
										"max": {"payloadSize": 500000000, "metadataSize": 2000},
										"dimensions": {"bucketName": "backup-bucket"}
									}
								]
							}
						]
					}
				},
				"errors": null
			}`))
		})

		got, err := client.FetchMonthlyUsage(context.Background(), "acc-123456", "cf-secret-token", "my-bucket", fixedNow)
		if err != nil {
			t.Fatalf("FetchMonthlyUsage error: %v", err)
		}

		if gotMethod != http.MethodPost {
			t.Fatalf("HTTP method=%q, want POST", gotMethod)
		}
		if gotURL != "https://api.cloudflare.com/client/v4/graphql" {
			t.Fatalf("GraphQL URL=%q, want https://api.cloudflare.com/client/v4/graphql", gotURL)
		}
		if gotAuthHeader != "Bearer cf-secret-token" {
			t.Fatalf("Authorization=%q, want %q", gotAuthHeader, "Bearer cf-secret-token")
		}
		if !strings.Contains(gotContentType, "application/json") {
			t.Fatalf("Content-Type=%q, want application/json", gotContentType)
		}

		vars, ok := gotBody["variables"].(map[string]any)
		if !ok {
			t.Fatalf("expected GraphQL variables object, got %#v", gotBody["variables"])
		}
		queryStr, _ := gotBody["query"].(string)
		if !strings.Contains(queryStr, "orderBy: [datetime_DESC]") {
			t.Fatalf("expected r2StorageAdaptiveGroups query to specify orderBy: [datetime_DESC], got:\n%s", queryStr)
		}
		storageIdx := strings.Index(queryStr, "r2StorageAdaptiveGroups")
		if storageIdx < 0 || !strings.Contains(queryStr[storageIdx:], "datetime") || !strings.Contains(queryStr[storageIdx:], "bucketName") {
			t.Fatalf("expected r2StorageAdaptiveGroups dimensions to request bucketName and datetime, got:\n%s", queryStr)
		}
		// Ensure "datetime" appears inside dimensions { ... } of r2StorageAdaptiveGroups, not just filter.
		dimsIdx := strings.LastIndex(queryStr, "dimensions")
		if dimsIdx < storageIdx || !strings.Contains(queryStr[dimsIdx:], "datetime") {
			t.Fatalf("expected r2StorageAdaptiveGroups dimensions block to include datetime, got:\n%s", queryStr)
		}
		if vars["accountTag"] != "acc-123456" {
			t.Fatalf("accountTag=%v, want acc-123456", vars["accountTag"])
		}
		// Operations window must start at UTC 1st of month 00:00:00Z.
		if vars["opsStart"] != "2026-12-01T00:00:00Z" {
			t.Fatalf("opsStart=%v, want 2026-12-01T00:00:00Z", vars["opsStart"])
		}
		// Storage window must look back 48h across month boundary so 1st-of-month 02:30 UTC catches snapshots.
		if vars["storageStart"] != "2026-11-29T02:30:00Z" {
			t.Fatalf("storageStart=%v, want 2026-11-29T02:30:00Z", vars["storageStart"])
		}

		if !got.AnalyticsVerified {
			t.Fatal("expected AnalyticsVerified=true")
		}
		if got.ThisBucketGraphQLBytes != 1_500_004_000 {
			t.Fatalf("ThisBucketGraphQLBytes=%d, want 1500004000", got.ThisBucketGraphQLBytes)
		}
		if got.OtherBucketsBytes != 2_500_012_000 {
			t.Fatalf("OtherBucketsBytes=%d, want 2500012000", got.OtherBucketsBytes)
		}
		// Class A: 120 + 3500 + 80 + 20 + 15 + 15 = 3750 (Delete/Abort excluded)
		if got.ClassAOps != 3750 {
			t.Fatalf("ClassAOps=%d, want 3750", got.ClassAOps)
		}
		// Class B: 4200 + 900 + 5 + 3 = 5108
		if got.ClassBOps != 5108 {
			t.Fatalf("ClassBOps=%d, want 5108", got.ClassBOps)
		}
	})

	t.Run("matches_jurisdiction_prefixed_bucket_and_surfaces_graphql_and_http_errors", func(t *testing.T) {
		mode := "ok"
		client := newInMemoryGraphQLClient(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode {
			case "gql_err":
				_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"authorization failed for account"}]}`))
				return
			case "http_403":
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"success":false}`))
				return
			case "empty_accounts":
				_, _ = w.Write([]byte(`{"data":{"viewer":{"accounts":[]}},"errors":null}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"data": {
					"viewer": {
						"accounts": [
							{
								"r2OperationsAdaptiveGroups": [],
								"r2StorageAdaptiveGroups": [
									{
										"max": {"payloadSize": 700000000, "metadataSize": 0},
										"dimensions": {"bucketName": "eu_my-bucket"}
									},
									{
										"max": {"payloadSize": 300000000, "metadataSize": 0},
										"dimensions": {"bucketName": "another-bucket"}
									}
								]
							}
						]
					}
				}
			}`))
		})

		got, err := client.FetchMonthlyUsage(context.Background(), "acc-123456", "cf-token", "my-bucket", fixedNow)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.ThisBucketGraphQLBytes != 700_000_000 || got.OtherBucketsBytes != 300_000_000 {
			t.Fatalf("jurisdiction bucket split mismatch: this=%d other=%d", got.ThisBucketGraphQLBytes, got.OtherBucketsBytes)
		}

		for _, errMode := range []string{"gql_err", "http_403", "empty_accounts"} {
			mode = errMode
			if _, err := client.FetchMonthlyUsage(context.Background(), "acc-123456", "cf-token", "my-bucket", fixedNow); err == nil {
				t.Fatalf("expected error for mode %q, got nil", errMode)
			}
		}
	})

	t.Run("latest_rfc3339_storage_snapshot_wins_even_when_smaller_or_varying_tz_and_fractional_seconds", func(t *testing.T) {
		client := newInMemoryGraphQLClient(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"data": {
					"viewer": {
						"accounts": [
							{
								"r2OperationsAdaptiveGroups": [],
								"r2StorageAdaptiveGroups": [
									{
										"max": {"payloadSize": 8500000000, "metadataSize": 50000},
										"dimensions": {"bucketName": "cleared-other-bucket", "datetime": "2026-11-30T23:00:00Z"}
									},
									{
										"max": {"payloadSize": 0, "metadataSize": 0},
										"dimensions": {"bucketName": "cleared-other-bucket", "datetime": "2026-12-01T01:00:00Z"}
									},
									{
										"max": {"payloadSize": 9000000000, "metadataSize": 0},
										"dimensions": {"bucketName": "frac-other-bucket", "datetime": "2026-12-01T02:00:00Z"}
									},
									{
										"max": {"payloadSize": 100, "metadataSize": 0},
										"dimensions": {"bucketName": "frac-other-bucket", "datetime": "2026-12-01T02:00:00.500Z"}
									},
									{
										"max": {"payloadSize": 7000000000, "metadataSize": 0},
										"dimensions": {"bucketName": "tz-other-bucket", "datetime": "2026-12-01T03:00:00+02:00"}
									},
									{
										"max": {"payloadSize": 250, "metadataSize": 0},
										"dimensions": {"bucketName": "tz-other-bucket", "datetime": "2026-12-01T01:30:00Z"}
									},
									{
										"max": {"payloadSize": 6000000000, "metadataSize": 0},
										"dimensions": {"bucketName": "my-bucket", "datetime": "2026-12-01T00:15:00Z"}
									},
									{
										"max": {"payloadSize": 400, "metadataSize": 0},
										"dimensions": {"bucketName": "my-bucket", "datetime": "2026-12-01T02:15:00Z"}
									}
								]
							}
						]
					}
				}
			}`))
		})

		got, err := client.FetchMonthlyUsage(context.Background(), "acc-123456", "cf-token", "my-bucket", fixedNow)
		if err != nil {
			t.Fatalf("FetchMonthlyUsage error: %v", err)
		}
		// Latest snapshots: cleared-other-bucket=0, frac-other-bucket=100, tz-other-bucket=250 -> OtherBucketsBytes=350
		if got.OtherBucketsBytes != 350 {
			t.Fatalf("OtherBucketsBytes=%d, want 350 (latest timestamped snapshots must override older deleted peaks)", got.OtherBucketsBytes)
		}
		if got.ThisBucketGraphQLBytes != 400 {
			t.Fatalf("ThisBucketGraphQLBytes=%d, want 400", got.ThisBucketGraphQLBytes)
		}
	})
}

func TestPreFlightUploadBlocksStorageOver9_5GB(t *testing.T) {
	t.Run("empty_bucket_single_file_9_500_000_001B_blocked", func(t *testing.T) {
		fake := newFakeRawS3()
		store := newTestStore(t)
		tm := NewTransferManager(fake, PartSizeBytes, nil)
		analytics := &staticAnalytics{
			result: AccountAnalytics{
				AnalyticsVerified: true,
			},
		}

		guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)
		_, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), 9_500_000_001)
		if err == nil {
			t.Fatal("expected *QuotaExceededError for 9,500,000,001 B upload, got nil")
		}

		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError, got %T: %v", err, err)
		}
		if qErr.EstStorageDelta != 9_500_000_001 {
			t.Fatalf("EstStorageDelta=%d, want 9500000001", qErr.EstStorageDelta)
		}
		if !strings.Contains(qErr.Error(), "9.50 GB") {
			t.Fatalf("expected error message to mention 9.50 GB risk, got %q", qErr.Error())
		}
	})

	t.Run("other_bucket_2GB_plus_8GB_file_exceeds_9_5GB_blocked", func(t *testing.T) {
		fake := newFakeRawS3()
		store := newTestStore(t)
		tm := NewTransferManager(fake, PartSizeBytes, nil)
		analytics := &staticAnalytics{
			result: AccountAnalytics{
				OtherBucketsBytes:      2_000_000_000,
				ThisBucketGraphQLBytes: 5_000_000_000, // stale deleted data in this bucket; live scan is 0
				AnalyticsVerified:      true,
			},
		}

		guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)
		snap, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), 8_000_000_000)
		if err == nil {
			t.Fatal("expected *QuotaExceededError for 2.0 GB + 8.0 GB = 10.0 GB > 9.5 GB")
		}
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError, got %T: %v", err, err)
		}
		if snap.UsedStorageBytes != 2_000_000_000 {
			t.Fatalf("UsedStorageBytes=%d, want 2000000000 (live this-bucket 0 + other-bucket 2 GB)", snap.UsedStorageBytes)
		}
		if qErr.EstStorageDelta != 8_000_000_000 {
			t.Fatalf("EstStorageDelta=%d, want 8000000000", qErr.EstStorageDelta)
		}
	})

	t.Run("empty_bucket_9GB_file_passes_cleans_stale_multipart_and_estimates_exact_ops", func(t *testing.T) {
		fake := newFakeRawS3()
		// Seed one stale >2h multipart upload (must be aborted) and one fresh 10m multipart upload (must remain).
		fake.multiparts["stale-mpu"] = &fakeMultipartState{
			key:       "sync-relay/files/old-abandoned.bin",
			uploadID:  "stale-mpu",
			initiated: time.Now().UTC().Add(-3 * time.Hour),
		}
		fake.multiparts["fresh-mpu"] = &fakeMultipartState{
			key:       "sync-relay/files/recent.bin",
			uploadID:  "fresh-mpu",
			initiated: time.Now().UTC().Add(-10 * time.Minute),
		}

		store := newTestStore(t)
		utcMonth := time.Now().UTC().Format("2006-01")
		tm := NewTransferManager(fake, PartSizeBytes, func(a, b int64) {
			_, _ = store.AddOps(utcMonth, a, b)
		})
		analytics := &staticAnalytics{
			result: AccountAnalytics{
				ThisBucketGraphQLBytes: 9_200_000_000, // stale GraphQL snapshot must NOT false-block when live bucket is empty
				OtherBucketsBytes:      0,
				AnalyticsVerified:      true,
			},
		}

		guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)
		const nineGB int64 = 9_000_000_000
		snap, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), nineGB)
		if err != nil {
			t.Fatalf("expected 9.0 GB upload into empty bucket to pass, got: %v", err)
		}
		if snap.UsedStorageBytes != 0 || snap.SafeStorageBytes != SafeStorageLimitBytes {
			t.Fatalf("unexpected storage snapshot: used=%d safe=%d", snap.UsedStorageBytes, snap.SafeStorageBytes)
		}
		if fake.abortMultipartCalls != 1 {
			t.Fatalf("AbortMultipart calls=%d, want 1 (stale >2h cleaned)", fake.abortMultipartCalls)
		}
		if _, exists := fake.multiparts["stale-mpu"]; exists {
			t.Fatal("expected stale-mpu to be aborted during PreFlightUpload")
		}
		if _, exists := fake.multiparts["fresh-mpu"]; !exists {
			t.Fatal("expected fresh-mpu (<2h) to be preserved")
		}
		// Pre-flight inspection itself performed 1 ListMultipartOlderThan + 1 ListObjects (2 Class A) and 1 ReadRemoteLedger (1 Class B), counted strictly once!
		gotOps := store.GetOps(utcMonth)
		if gotOps.ClassAOps != 2 || gotOps.ClassBOps != 1 {
			t.Fatalf("expected inspection ops (A:2, B:1) without double counting, got (A:%d, B:%d)", gotOps.ClassAOps, gotOps.ClassBOps)
		}

		// Verify exact 9 GB delta formula at boundary:
		// ceil(9_000_000_000 / 67_108_864) = 135 parts -> uploadA = 2 + 135 = 137 -> estA = 137 + 4 = 141;
		// estB = 135 + 60 + 5 = 200.
		analyticsHigh := &staticAnalytics{
			result: AccountAnalytics{
				ClassAOps:         SafeClassALimitOps - 140, // 949,860 + 141 = 950,001 > 950,000
				AnalyticsVerified: true,
			},
		}
		guardBoundary := NewQuotaGuard(fake, tm, analyticsHigh, newTestStore(t), PartSizeBytes)
		_, err = guardBoundary.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), nineGB)
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError at exact Class A boundary, got %v", err)
		}
		if qErr.EstClassADelta != 141 || qErr.EstClassBDelta != 200 || qErr.EstStorageDelta != nineGB {
			t.Fatalf("9GB deltas=(S:%d, A:%d, B:%d), want (S:%d, A:141, B:200)",
				qErr.EstStorageDelta, qErr.EstClassADelta, qErr.EstClassBDelta, nineGB)
		}
	})
}

func TestPreFlightBlocksClassAAndClassBAt95Percent(t *testing.T) {
	utcMonth := time.Now().UTC().Format("2006-01")

	t.Run("local_ledger_949950_plus_145_upload_ops_blocks_despite_lagging_graphql", func(t *testing.T) {
		fake := newFakeRawS3()
		store := newTestStore(t)
		if _, err := store.AddOps(utcMonth, 949_950, 1000); err != nil {
			t.Fatalf("AddOps: %v", err)
		}

		// Seed remote ledger lagging at 910,000 and GraphQL lagging at 900,000.
		tm := NewTransferManager(fake, PartSizeBytes, nil)
		if err := tm.WriteRemoteLedger(context.Background(), "sync-relay/", RemoteLedger{
			Month:     utcMonth,
			ClassAOps: 910_000,
			ClassBOps: 500,
		}); err != nil {
			t.Fatalf("WriteRemoteLedger: %v", err)
		}

		analytics := &staticAnalytics{
			result: AccountAnalytics{
				ClassAOps:         900_000,
				ClassBOps:         500,
				AnalyticsVerified: true,
			},
		}

		guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)
		// 141 parts -> 140 * 64 MiB + 1 B: uploadA = 2 + 141 = 143 -> estA = 143 + 4 = 147 Class A ops!
		fileSizeFor147A := 140*PartSizeBytes + 1
		_, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), fileSizeFor147A)
		if err == nil {
			t.Fatal("expected *QuotaExceededError when local ledger (949,950 + inspection) + 147 > 950,000")
		}
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError, got %T: %v", err, err)
		}
		if qErr.EstClassADelta != 147 {
			t.Fatalf("EstClassADelta=%d, want 147", qErr.EstClassADelta)
		}
		// 949,950 + 2 inspection Class A ops (ListMultipartOlderThan + ListObjects) = 949,952
		if qErr.Snapshot.UsedClassAOps != 949_952 {
			t.Fatalf("Snapshot.UsedClassAOps=%d, want 949952 (local 949950 + 2 inspection ops)", qErr.Snapshot.UsedClassAOps)
		}
	})

	t.Run("fallback_without_cf_api_token_uses_max_remote_and_local_ledger_with_chinese_notice", func(t *testing.T) {
		fake := newFakeRawS3()
		// Add a non-relay object in the same bucket + a relay object under sync-relay/files/
		fake.objects["manual-archive/photo.raw"] = &fakeStoredObject{
			data: make([]byte, 1024),
		}
		fake.objects["sync-relay/files/docs/report.pdf"] = &fakeStoredObject{
			data: make([]byte, 2048),
		}

		store := newTestStore(t)
		if _, err := store.AddOps(utcMonth, 400, 9_499_960); err != nil {
			t.Fatalf("AddOps: %v", err)
		}

		tm := NewTransferManager(fake, PartSizeBytes, nil)
		// Remote ledger has higher Class A (12,000), local ledger has higher Class B (9,499,960).
		if err := tm.WriteRemoteLedger(context.Background(), "sync-relay/", RemoteLedger{
			Month:     utcMonth,
			ClassAOps: 12_000,
			ClassBOps: 50_000,
		}); err != nil {
			t.Fatalf("WriteRemoteLedger: %v", err)
		}

		analytics := &staticAnalytics{}
		guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)

		// Empty CFAPIToken -> must not call GraphQL, must set AnalyticsVerified=false & Chinese Notice,
		// and must block upload because Class B (9,499,960 + 1 ReadRemoteLedger + 61 estB > 9,500,000).
		snap, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig(""), 1024)
		if analytics.calls.Load() != 0 {
			t.Fatalf("expected 0 GraphQL calls when CFAPIToken is empty, got %d", analytics.calls.Load())
		}
		if snap.AnalyticsVerified {
			t.Fatal("expected AnalyticsVerified=false without CFAPIToken")
		}
		if strings.TrimSpace(snap.Notice) == "" || !strings.Contains(snap.Notice, "Token") {
			t.Fatalf("expected Chinese fallback Notice mentioning Token, got %q", snap.Notice)
		}
		if snap.UsedClassAOps != 12_000 {
			t.Fatalf("UsedClassAOps=%d, want 12000 from remoteLedger", snap.UsedClassAOps)
		}
		if snap.UsedClassBOps != 9_499_961 {
			t.Fatalf("UsedClassBOps=%d, want 9499961 (local 9499960 + 1 ReadRemoteLedger)", snap.UsedClassBOps)
		}
		// Storage must include manual-archive/photo.raw (1024) + sync-relay/files/docs/report.pdf (2048) + .usage ledger JSON
		if snap.UsedStorageBytes <= 1024+2048 {
			t.Fatalf("expected UsedStorageBytes to sum all bucket objects (>3072), got %d", snap.UsedStorageBytes)
		}
		if len(snap.RelayPendingObjects) != 1 || snap.RelayPendingObjects[0].RelPath != "docs/report.pdf" {
			t.Fatalf("expected only relay file with RelPath=docs/report.pdf, got %+v", snap.RelayPendingObjects)
		}

		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError on Class B 95%% breach, got %v", err)
		}
	})

	t.Run("maxed_out_local_ledger_breaker_skips_r2_s3_network_calls", func(t *testing.T) {
		counting := &countingRawS3{fakeRawS3: newFakeRawS3()}
		store := newTestStore(t)
		if _, err := store.AddOps(utcMonth, SafeClassALimitOps, 0); err != nil {
			t.Fatalf("AddOps: %v", err)
		}

		tm := NewTransferManager(counting, PartSizeBytes, nil)
		guard := NewQuotaGuard(counting, tm, nil, store, PartSizeBytes)

		_, err := guard.PreFlightUpload(context.Background(), sampleQuotaConfig(""), 512)
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError, got %v", err)
		}
		if counting.listObjectsCalls.Load() != 0 || counting.listMultipartCalls.Load() != 0 || counting.getRangeCallsCount.Load() != 0 {
			t.Fatalf("expected 0 R2 S3 calls when local ledger already at SafeClassALimitOps, got list=%d mpu=%d get=%d",
				counting.listObjectsCalls.Load(), counting.listMultipartCalls.Load(), counting.getRangeCallsCount.Load())
		}

		// Also verify Class B maxed-out breaker on PreFlightDownload blocks with 0 R2 S3 calls.
		storeMaxB := newTestStore(t)
		if _, err := storeMaxB.AddOps(utcMonth, 0, SafeClassBLimitOps); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		guardMaxB := NewQuotaGuard(counting, tm, nil, storeMaxB, PartSizeBytes)
		_, _, err = guardMaxB.PreFlightDownload(context.Background(), sampleQuotaConfig(""))
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError on PreFlightDownload when local ClassBOps == SafeClassBLimitOps, got %v", err)
		}
		if counting.listObjectsCalls.Load() != 0 || counting.getRangeCallsCount.Load() != 0 {
			t.Fatalf("expected 0 R2 S3 calls on Class B maxed-out PreFlightDownload, got list=%d get=%d",
				counting.listObjectsCalls.Load(), counting.getRangeCallsCount.Load())
		}
	})

	t.Run("graphql_maxed_out_breaker_skips_r2_s3_calls_even_when_local_store_is_zero_or_nil", func(t *testing.T) {
		counting := &countingRawS3{fakeRawS3: newFakeRawS3()}
		freshStore := newTestStore(t) // 0 local Class A / Class B ops (fresh install / second machine)
		tm := NewTransferManager(counting, PartSizeBytes, nil)

		analyticsMaxA := &staticAnalytics{
			result: AccountAnalytics{
				ClassAOps:         SafeClassALimitOps, // 950,000 Class A ops reported by GraphQL
				ClassBOps:         120,
				AnalyticsVerified: true,
			},
		}

		guardFresh := NewQuotaGuard(counting, tm, analyticsMaxA, freshStore, PartSizeBytes)
		var qErr *QuotaExceededError
		if _, err := guardFresh.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), 512); !errors.As(err, &qErr) {
			t.Fatalf("expected PreFlightUpload *QuotaExceededError when GraphQL reports 950,000 Class A ops, got %v", err)
		}
		if _, _, err := guardFresh.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token")); !errors.As(err, &qErr) {
			t.Fatalf("expected PreFlightDownload *QuotaExceededError when GraphQL reports 950,000 Class A ops, got %v", err)
		}

		// Also verify store == nil does not prevent GraphQL fast circuit-breaker from firing.
		guardNilStore := NewQuotaGuard(counting, tm, analyticsMaxA, nil, PartSizeBytes)
		if _, err := guardNilStore.PreFlightUpload(context.Background(), sampleQuotaConfig("cf-token"), 512); !errors.As(err, &qErr) {
			t.Fatalf("expected PreFlightUpload *QuotaExceededError with nil store when GraphQL reports 950,000 Class A ops, got %v", err)
		}

		if counting.listObjectsCalls.Load() != 0 || counting.listMultipartCalls.Load() != 0 || counting.getRangeCallsCount.Load() != 0 {
			t.Fatalf("expected 0 R2 S3 calls when GraphQL already at SafeClassALimitOps, got list=%d mpu=%d get=%d",
				counting.listObjectsCalls.Load(), counting.listMultipartCalls.Load(), counting.getRangeCallsCount.Load())
		}
	})
}

func TestPreFlightDownloadHeadPollAndJSONSerialization(t *testing.T) {
	utcMonth := time.Now().UTC().Format("2006-01")

	t.Run("preflight_download_estimates_chunks_and_allows_draining_over_9_5GB_storage", func(t *testing.T) {
		const testPartSize = 1024
		fake := newFakeRawS3()
		fake.objects["sync-relay/files/zero.txt"] = &fakeStoredObject{data: nil}                 // 0 B -> 1 chunk
		fake.objects["sync-relay/files/sub/chunked.bin"] = &fakeStoredObject{data: make([]byte, 2500)} // 2500 B -> 3 chunks

		store := newTestStore(t)
		tm := NewTransferManager(fake, testPartSize, nil)
		analytics := &staticAnalytics{
			result: AccountAnalytics{
				OtherBucketsBytes: 9_600_000_000, // Even if account storage > 9.5 GB, downloader must be allowed to drain & delete!
				AnalyticsVerified: true,
			},
		}

		guard := NewQuotaGuard(fake, tm, analytics, store, testPartSize)
		snap, objs, err := guard.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token"))
		if err != nil {
			t.Fatalf("PreFlightDownload should succeed so downloader can drain R2, got: %v", err)
		}
		if len(objs) != 2 {
			t.Fatalf("expected 2 pending relay objects, got %d", len(objs))
		}
		if snap.UsedStorageBytes != 9_600_000_000+2500 {
			t.Fatalf("UsedStorageBytes=%d, want %d", snap.UsedStorageBytes, 9_600_000_000+2500)
		}

		// For N=2 pending objects (0 B -> 1 chunk, 2500 B -> 3 chunks -> chunkSum=4):
		// Remaining downstream ops: estA = N + 1 = 3, estB = chunkSum + 2*N + 1 = 4 + 4 + 1 = 9.
		// Pre-flight inspectQuota itself executes 1 ListObjects (1 A) and 1 ReadRemoteLedger (1 B).

		// 1) Class B boundary: SafeClassBLimitOps - 10 + 1 (ReadRemoteLedger) + 9 (estB) == 9,500,000 -> passes!
		storeExactB := newTestStore(t)
		if _, err := storeExactB.AddOps(utcMonth, 10, SafeClassBLimitOps-10); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		guardExactB := NewQuotaGuard(fake, tm, analytics, storeExactB, testPartSize)
		if _, _, err := guardExactB.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token")); err != nil {
			t.Fatalf("expected PreFlightDownload at exact 9,500,000 Class B ceiling to pass, got %v", err)
		}

		// Push Class B to SafeClassBLimitOps - 9 -> + 1 ReadRemoteLedger + 9 estB = 9,500,001 -> blocked!
		storeHighB := newTestStore(t)
		if _, err := storeHighB.AddOps(utcMonth, 10, SafeClassBLimitOps-9); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		guardHighB := NewQuotaGuard(fake, tm, analytics, storeHighB, testPartSize)
		_, _, err = guardHighB.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token"))
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError on download Class B overflow, got %v", err)
		}
		if qErr.EstClassADelta != 3 || qErr.EstClassBDelta != 9 || qErr.EstStorageDelta != 0 {
			t.Fatalf("download deltas=(S:%d, A:%d, B:%d), want (S:0, A:3, B:9)",
				qErr.EstStorageDelta, qErr.EstClassADelta, qErr.EstClassBDelta)
		}

		// 2) Class A boundary: SafeClassALimitOps - 4 + 1 (ListObjects) + 3 (estA) == 950,000 -> passes!
		storeExactA := newTestStore(t)
		if _, err := storeExactA.AddOps(utcMonth, SafeClassALimitOps-4, 10); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		guardExactA := NewQuotaGuard(fake, tm, analytics, storeExactA, testPartSize)
		if _, _, err := guardExactA.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token")); err != nil {
			t.Fatalf("expected PreFlightDownload at exact 950,000 Class A ceiling to pass, got %v", err)
		}

		// Push Class A to SafeClassALimitOps - 3 -> + 1 ListObjects + 3 estA = 950,001 -> blocked!
		storeHighA := newTestStore(t)
		if _, err := storeHighA.AddOps(utcMonth, SafeClassALimitOps-3, 10); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		guardHighA := NewQuotaGuard(fake, tm, analytics, storeHighA, testPartSize)
		_, _, err = guardHighA.PreFlightDownload(context.Background(), sampleQuotaConfig("cf-token"))
		var qErrA *QuotaExceededError
		if !errors.As(err, &qErrA) {
			t.Fatalf("expected *QuotaExceededError on multi-object download Class A overflow, got %v", err)
		}
		if qErrA.EstClassADelta != 3 || qErrA.EstClassBDelta != 9 {
			t.Fatalf("download Class A block deltas=(A:%d, B:%d), want (A:3, B:9)", qErrA.EstClassADelta, qErrA.EstClassBDelta)
		}
	})

	t.Run("preflight_head_poll_enforces_95_percent_breaker_and_json_tags_are_camelcase", func(t *testing.T) {
		fake := newFakeRawS3()
		store := newTestStore(t)
		if _, err := store.AddOps(utcMonth, 100, SafeClassBLimitOps-1); err != nil {
			t.Fatalf("AddOps: %v", err)
		}

		guard := NewQuotaGuard(fake, nil, nil, store, PartSizeBytes)
		// 9,499,999 + 1 == 9,500,000 -> allowed
		if err := guard.PreFlightHeadPoll(context.Background(), sampleQuotaConfig("")); err != nil {
			t.Fatalf("expected PreFlightHeadPoll at 9,499,999 to pass, got %v", err)
		}

		// Increment by 1 -> 9,500,000 + 1 > 9,500,000 -> blocked!
		if _, err := store.AddOps(utcMonth, 0, 1); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
		err := guard.PreFlightHeadPoll(context.Background(), sampleQuotaConfig(""))
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError at 9,500,000 Class B ops, got %v", err)
		}
		if qErr.EstClassBDelta != 1 {
			t.Fatalf("EstClassBDelta=%d, want 1", qErr.EstClassBDelta)
		}

		rawJSON, err := json.Marshal(qErr)
		if err != nil {
			t.Fatalf("json.Marshal(QuotaExceededError): %v", err)
		}
		jsonStr := string(rawJSON)
		for _, wantKey := range []string{
			`"reasons"`,
			`"snapshot"`,
			`"estStorageDelta"`,
			`"estClassADelta"`,
			`"estClassBDelta"`,
			`"usedStorageBytes"`,
			`"safeStorageBytes"`,
			`"usedClassAOps"`,
			`"safeClassAOps"`,
			`"usedClassBOps"`,
			`"safeClassBOps"`,
			`"relayPendingObjects"`,
			`"analyticsVerified"`,
			`"notice"`,
			`"checkedAt"`,
		} {
			if !strings.Contains(jsonStr, wantKey) {
				t.Fatalf("JSON output missing camelCase field %s: %s", wantKey, jsonStr)
			}
		}
	})
}

func TestPreFlightUploadSegmentsBlocksWhenRemainingTotalOpsExceed95Percent(t *testing.T) {
	fake := newFakeRawS3()
	// Put a segmented object in the bucket to also confirm inspectQuota normalizes RelPath/SegmentIndex/SegmentTotal.
	fake.objects["sync-relay/files/big.mkv.r2seg.000001_of_000003"] = &fakeStoredObject{
		data: make([]byte, 100),
	}

	store := newTestStore(t)
	tm := NewTransferManager(fake, PartSizeBytes, nil)
	analytics := &staticAnalytics{
		result: AccountAnalytics{
			ClassAOps:         SafeClassALimitOps - 200, // 949,800: seg 1 alone (~126 A) fits, but 3 segments (~322 A) exceed!
			ClassBOps:         100,
			AnalyticsVerified: true,
		},
	}

	guard := NewQuotaGuard(fake, tm, analytics, store, PartSizeBytes)
	segSizes := []int64{8_000_000_000, 8_000_000_000, 4_000_000_000}
	snap, err := guard.PreFlightUploadSegments(context.Background(), sampleQuotaConfig("cf-token"), segSizes[0], segSizes)
	if err == nil {
		t.Fatal("expected *QuotaExceededError when remaining 3 segments exceed 95% Class A limit")
	}

	var qErr *QuotaExceededError
	if !errors.As(err, &qErr) {
		t.Fatalf("expected *QuotaExceededError, got %T: %v", err, err)
	}
	if qErr.EstStorageDelta != 8_000_000_000 {
		t.Fatalf("EstStorageDelta=%d, want 8000000000 (current segment only)", qErr.EstStorageDelta)
	}
	// Storage (100 + 8 GB <= 9.50 GB) must pass; only Class A should trigger the rejection.
	if strings.Contains(qErr.Error(), "标准存储空间") {
		t.Fatalf("storage should pass for 8.00 GB segment, got error: %v", qErr)
	}
	if qErr.EstClassADelta <= 200 {
		t.Fatalf("EstClassADelta=%d, want > 200 (sum of all 3 remaining segments)", qErr.EstClassADelta)
	}
	if len(snap.RelayPendingObjects) != 1 ||
		snap.RelayPendingObjects[0].RelPath != "big.mkv" ||
		snap.RelayPendingObjects[0].SegmentIndex != 1 ||
		snap.RelayPendingObjects[0].SegmentTotal != 3 {
		t.Fatalf("expected normalized pending segment metadata in snapshot, got %+v", snap.RelayPendingObjects)
	}
}

func TestQuotaPreFlightCustomPartSizeMB(t *testing.T) {
	const size128MiB = int64(128) * 1024 * 1024

	// 1. PreFlightUpload for 128 MiB at UploadConcurrency = 8:
	//    - PartSizeMB = 0:  uploadA = 2 + 8 = 10 (+ 4 downstream = 14), downloadChunks = 2 (+ 60 + 5 = 67)
	//    - PartSizeMB = 64: uploadA = 2 + 2 = 4  (+ 4 downstream = 8),  downloadChunks = 2 (+ 60 + 5 = 67)
	//    - PartSizeMB = 16: uploadA = 2 + 8 = 10 (+ 4 downstream = 14), downloadChunks = 8 (+ 60 + 5 = 73)
	uploadCases := []struct {
		name       string
		partSizeMB int
		wantEstA   int64
		wantEstB   int64
	}{
		{name: "auto_0_adaptive_16MiB_upload_64MiB_download", partSizeMB: 0, wantEstA: 14, wantEstB: 67},
		{name: "fixed_64MiB_upload_and_download", partSizeMB: 64, wantEstA: 8, wantEstB: 67},
		{name: "fixed_16MiB_upload_and_download", partSizeMB: 16, wantEstA: 14, wantEstB: 73},
	}

	for _, tc := range uploadCases {
		t.Run("upload_"+tc.name, func(t *testing.T) {
			fake := newFakeRawS3()
			tm := NewTransferManagerForConfig(fake, tc.partSizeMB, 8, nil)
			// Trigger QuotaExceededError on Class A boundary so we can inspect exact EstClassADelta & EstClassBDelta.
			analytics := &staticAnalytics{
				result: AccountAnalytics{
					ClassAOps:         SafeClassALimitOps - (tc.wantEstA - 1),
					AnalyticsVerified: true,
				},
			}
			guard := NewQuotaGuard(fake, tm, analytics, newTestStore(t), 0)

			cfg := sampleQuotaConfig("cf-token")
			cfg.UploadConcurrency = 8
			cfg.PartSizeMB = tc.partSizeMB

			_, err := guard.PreFlightUpload(context.Background(), cfg, size128MiB)
			var qErr *QuotaExceededError
			if !errors.As(err, &qErr) {
				t.Fatalf("expected *QuotaExceededError at boundary, got %v", err)
			}
			if qErr.EstClassADelta != tc.wantEstA || qErr.EstClassBDelta != tc.wantEstB {
				t.Fatalf("PartSizeMB=%d upload deltas=(A:%d, B:%d), want (A:%d, B:%d)",
					tc.partSizeMB, qErr.EstClassADelta, qErr.EstClassBDelta, tc.wantEstA, tc.wantEstB)
			}

			// One op lower must pass cleanly.
			analyticsPass := &staticAnalytics{
				result: AccountAnalytics{
					ClassAOps:         SafeClassALimitOps - tc.wantEstA,
					AnalyticsVerified: true,
				},
			}
			guardPass := NewQuotaGuard(fake, tm, analyticsPass, newTestStore(t), PartSizeBytes)
			if _, err := guardPass.PreFlightUpload(context.Background(), cfg, size128MiB); err != nil {
				t.Fatalf("PartSizeMB=%d expected PreFlightUpload at exact Class A limit to pass, got %v", tc.partSizeMB, err)
			}
		})
	}

	// Also verify > 50 GiB segment with fixed 5 MiB clamps upload part size to 7 MiB (8778 parts <= 10,000) in QuotaGuard.
	t.Run("upload_60GiB_fixed_5MiB_clamps_to_10000_parts_ceiling", func(t *testing.T) {
		const sixtyGiB = int64(60) * 1024 * 1024 * 1024
		fake := newFakeRawS3()
		tm := NewTransferManagerForConfig(fake, 5, 8, nil)
		// ceilDiv(60 GiB, 7 MiB) = 8778 upload parts -> uploadA = 2 + 8778 = 8780 -> estA = 8780 + 4 = 8784
		// downloadChunks uses 5 MiB Range requests: ceilDiv(60 GiB, 5 MiB) = 12288 -> estB = 12288 + 60 + 5 = 12353
		const (
			wantEstA = int64(8784)
			wantEstB = int64(12353)
		)
		analytics := &staticAnalytics{
			result: AccountAnalytics{
				ClassAOps:         SafeClassALimitOps - (wantEstA - 1),
				AnalyticsVerified: true,
			},
		}
		guard := NewQuotaGuard(fake, tm, analytics, newTestStore(t), PartSizeBytes)
		cfg := sampleQuotaConfig("cf-token")
		cfg.PartSizeMB = 5
		cfg.UploadConcurrency = 8

		_, err := guard.PreFlightUploadSegments(context.Background(), cfg, DefaultRelaySegmentBytes, []int64{sixtyGiB})
		var qErr *QuotaExceededError
		if !errors.As(err, &qErr) {
			t.Fatalf("expected *QuotaExceededError, got %v", err)
		}
		if qErr.EstClassADelta != wantEstA || qErr.EstClassBDelta != wantEstB {
			t.Fatalf("60 GiB @ 5 MiB deltas=(A:%d, B:%d), want (A:%d, B:%d)",
				qErr.EstClassADelta, qErr.EstClassBDelta, wantEstA, wantEstB)
		}
	})

	// 2. PreFlightDownload with a pending 128 MiB object:
	//    - PartSizeMB = 0 or 64: 2 range chunks -> estB = 2 + 2*1 + 1 = 5 (estA = 2)
	//    - PartSizeMB = 16:      8 range chunks -> estB = 8 + 2*1 + 1 = 11 (estA = 2)
	downloadCases := []struct {
		name       string
		partSizeMB int
		wantChunks int64
	}{
		{name: "auto_0_64MiB_chunks", partSizeMB: 0, wantChunks: 2},
		{name: "fixed_64MiB_chunks", partSizeMB: 64, wantChunks: 2},
		{name: "fixed_16MiB_chunks", partSizeMB: 16, wantChunks: 8},
	}

	for _, tc := range downloadCases {
		t.Run("download_"+tc.name, func(t *testing.T) {
			fake := newFakeRawS3()
			// Seed a lightweight fake object whose len(data) == 128 MiB.
			fake.objects["sync-relay/files/pending128.bin"] = &fakeStoredObject{
				data: make([]byte, size128MiB),
			}

			wantEstB := tc.wantChunks + 2*1 + 1
			tm := NewTransferManagerForConfig(fake, tc.partSizeMB, 8, nil)
			analytics := &staticAnalytics{
				result: AccountAnalytics{
					ClassBOps:         SafeClassBLimitOps - (wantEstB - 1),
					AnalyticsVerified: true,
				},
			}
			guard := NewQuotaGuard(fake, tm, analytics, newTestStore(t), 0)

			cfg := sampleQuotaConfig("cf-token")
			cfg.PartSizeMB = tc.partSizeMB

			_, _, err := guard.PreFlightDownload(context.Background(), cfg)
			var qErr *QuotaExceededError
			if !errors.As(err, &qErr) {
				t.Fatalf("PartSizeMB=%d expected *QuotaExceededError on Class B boundary, got %v", tc.partSizeMB, err)
			}
			if qErr.EstClassADelta != 2 || qErr.EstClassBDelta != wantEstB {
				t.Fatalf("PartSizeMB=%d download deltas=(A:%d, B:%d), want (A:2, B:%d)",
					tc.partSizeMB, qErr.EstClassADelta, qErr.EstClassBDelta, wantEstB)
			}
		})
	}
}
