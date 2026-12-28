package r2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultGraphQLEndpoint    = "https://api.cloudflare.com/client/v4/graphql"
	defaultGraphQLHTTPTimeout = 15 * time.Second
	storageSnapshotLookback   = 48 * time.Hour
	maxGraphQLResponseBytes   = 4 * 1024 * 1024
)

const r2MonthlyUsageGraphQLQuery = `query R2MonthlyUsage(
  $accountTag: string!
  $opsStart: Time!
  $opsEnd: Time!
  $storageStart: Time!
  $storageEnd: Time!
) {
  viewer {
    accounts(filter: { accountTag: $accountTag }) {
      r2OperationsAdaptiveGroups(
        limit: 10000
        filter: {
          datetime_geq: $opsStart
          datetime_leq: $opsEnd
        }
      ) {
        sum {
          requests
        }
        dimensions {
          actionType
        }
      }
      r2StorageAdaptiveGroups(
        limit: 10000
        orderBy: [datetime_DESC]
        filter: {
          datetime_geq: $storageStart
          datetime_leq: $storageEnd
        }
      ) {
        max {
          payloadSize
          metadataSize
        }
        dimensions {
          bucketName
          datetime
        }
      }
    }
  }
}`

// AccountAnalytics summarizes Cloudflare account-wide R2 storage and monthly operation usage.
type AccountAnalytics struct {
	OtherBucketsBytes      int64  `json:"otherBucketsBytes"`
	ThisBucketGraphQLBytes int64  `json:"thisBucketGraphQLBytes"`
	ClassAOps              int64  `json:"classAOps"`
	ClassBOps              int64  `json:"classBOps"`
	AnalyticsVerified      bool   `json:"analyticsVerified"`
	Warning                string `json:"warning"`
}

// AnalyticsAPI queries account-level Cloudflare R2 monthly operations and storage usage.
type AnalyticsAPI interface {
	FetchMonthlyUsage(ctx context.Context, accountID, apiToken, bucketName string, now time.Time) (AccountAnalytics, error)
}

// GraphQLAnalyticsClient queries Cloudflare's GraphQL Analytics API (/client/v4/graphql).
type GraphQLAnalyticsClient struct {
	httpClient *http.Client
	endpoint   string
}

var _ AnalyticsAPI = (*GraphQLAnalyticsClient)(nil)

// NewGraphQLAnalyticsClient creates a GraphQLAnalyticsClient with safe defaults when
// httpClient is nil (15s timeout) or endpoint is empty (Cloudflare v4 GraphQL URL).
func NewGraphQLAnalyticsClient(httpClient *http.Client, endpoint string) *GraphQLAnalyticsClient {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultGraphQLHTTPTimeout}
	}
	cleanEndpoint := strings.TrimSpace(endpoint)
	if cleanEndpoint == "" {
		cleanEndpoint = defaultGraphQLEndpoint
	}
	return &GraphQLAnalyticsClient{
		httpClient: httpClient,
		endpoint:   cleanEndpoint,
	}
}

type graphQLRequest struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables"`
}

type graphQLResponse struct {
	Data *struct {
		Viewer *struct {
			Accounts []struct {
				Operations []struct {
					Sum struct {
						Requests int64 `json:"requests"`
					} `json:"sum"`
					Dimensions struct {
						ActionType string `json:"actionType"`
					} `json:"dimensions"`
				} `json:"r2OperationsAdaptiveGroups"`
				Storage []struct {
					Max struct {
						PayloadSize  int64 `json:"payloadSize"`
						MetadataSize int64 `json:"metadataSize"`
					} `json:"max"`
					Dimensions struct {
						BucketName string `json:"bucketName"`
						Datetime   string `json:"datetime,omitempty"`
					} `json:"dimensions"`
				} `json:"r2StorageAdaptiveGroups"`
			} `json:"accounts"`
		} `json:"viewer"`
	} `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

// FetchMonthlyUsage queries r2OperationsAdaptiveGroups over [UTCMonthStart, now] and
// r2StorageAdaptiveGroups over [now - 48h, now] so recent periodic storage snapshots are
// captured even immediately after UTC midnight on the 1st of a month.
func (c *GraphQLAnalyticsClient) FetchMonthlyUsage(
	ctx context.Context,
	accountID, apiToken, bucketName string,
	now time.Time,
) (AccountAnalytics, error) {
	if err := ctx.Err(); err != nil {
		return AccountAnalytics{}, err
	}

	cleanAccountID := strings.TrimSpace(accountID)
	if cleanAccountID == "" {
		return AccountAnalytics{}, errors.New("cloudflare accountId is empty")
	}
	cleanToken := strings.TrimSpace(apiToken)
	if cleanToken == "" {
		return AccountAnalytics{}, errors.New("cloudflare API token is empty")
	}
	cleanTargetBucket := strings.TrimSpace(bucketName)

	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	opsStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	storageStart := now.Add(-storageSnapshotLookback)

	reqPayload := graphQLRequest{
		Query: r2MonthlyUsageGraphQLQuery,
		Variables: map[string]any{
			"accountTag":   cleanAccountID,
			"opsStart":     opsStart.Format(time.RFC3339),
			"opsEnd":       now.Format(time.RFC3339),
			"storageStart": storageStart.Format(time.RFC3339),
			"storageEnd":   now.Format(time.RFC3339),
		},
	}

	rawReq, err := json.Marshal(reqPayload)
	if err != nil {
		return AccountAnalytics{}, fmt.Errorf("encode graphql request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return AccountAnalytics{}, fmt.Errorf("build graphql request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+cleanToken)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return AccountAnalytics{}, fmt.Errorf("execute cloudflare graphql request: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxGraphQLResponseBytes))
	if err != nil {
		return AccountAnalytics{}, fmt.Errorf("read cloudflare graphql response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		snippet := strings.TrimSpace(string(rawResp))
		if len(snippet) > 256 {
			snippet = snippet[:256]
		}
		return AccountAnalytics{}, fmt.Errorf("cloudflare graphql HTTP %d: %s", resp.StatusCode, snippet)
	}

	var parsed graphQLResponse
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return AccountAnalytics{}, fmt.Errorf("decode cloudflare graphql response: %w", err)
	}
	if len(parsed.Errors) > 0 {
		msgs := make([]string, 0, len(parsed.Errors))
		for _, ge := range parsed.Errors {
			if m := strings.TrimSpace(ge.Message); m != "" {
				msgs = append(msgs, m)
			}
		}
		return AccountAnalytics{}, fmt.Errorf("cloudflare graphql error: %s", strings.Join(msgs, "; "))
	}
	if parsed.Data == nil || parsed.Data.Viewer == nil || len(parsed.Data.Viewer.Accounts) == 0 {
		return AccountAnalytics{}, errors.New("cloudflare graphql returned no accessible account analytics data")
	}

	type bucketSnap struct {
		bytes   int64
		ts      time.Time
		hasTime bool
	}
	byBucket := make(map[string]bucketSnap)

	var classA, classB int64
	for _, acct := range parsed.Data.Viewer.Accounts {
		for _, op := range acct.Operations {
			reqs := op.Sum.Requests
			if reqs <= 0 {
				continue
			}
			isA, isB := classifyR2Action(op.Dimensions.ActionType)
			if isA {
				classA += reqs
			} else if isB {
				classB += reqs
			}
		}

		for _, st := range acct.Storage {
			bName := strings.TrimSpace(st.Dimensions.BucketName)
			if bName == "" {
				continue
			}
			payload := st.Max.PayloadSize
			if payload < 0 {
				payload = 0
			}
			meta := st.Max.MetadataSize
			if meta < 0 {
				meta = 0
			}
			total := payload + meta
			ts, hasTime := parseSnapshotTime(st.Dimensions.Datetime)

			prev, exists := byBucket[bName]
			if !exists {
				byBucket[bName] = bucketSnap{bytes: total, ts: ts, hasTime: hasTime}
				continue
			}
			switch {
			case hasTime && prev.hasTime:
				if ts.After(prev.ts) || (ts.Equal(prev.ts) && total > prev.bytes) {
					byBucket[bName] = bucketSnap{bytes: total, ts: ts, hasTime: true}
				}
			case hasTime && !prev.hasTime:
				byBucket[bName] = bucketSnap{bytes: total, ts: ts, hasTime: true}
			case !hasTime && prev.hasTime:
				// Keep timestamped snapshot over untimestamped entry.
			default:
				if total > prev.bytes {
					byBucket[bName] = bucketSnap{bytes: total}
				}
			}
		}
	}

	var thisBucketBytes, otherBucketsBytes int64
	for bName, snap := range byBucket {
		if matchesBucketName(bName, cleanTargetBucket) {
			thisBucketBytes += snap.bytes
		} else {
			otherBucketsBytes += snap.bytes
		}
	}

	return AccountAnalytics{
		OtherBucketsBytes:      otherBucketsBytes,
		ThisBucketGraphQLBytes: thisBucketBytes,
		ClassAOps:              classA,
		ClassBOps:              classB,
		AnalyticsVerified:      true,
	}, nil
}

// classifyR2Action classifies Cloudflare R2 GraphQL actionType strings into Class A, Class B,
// or free operations per Cloudflare R2 pricing documentation.
func classifyR2Action(actionType string) (isClassA, isClassB bool) {
	act := strings.ToLower(strings.TrimSpace(actionType))
	if act == "" {
		return false, false
	}

	switch act {
	// Free R2 operations: deletions and multipart aborts cost 0 Class A and 0 Class B ops.
	case "deleteobject", "deleteobjects", "abortmultipartupload":
		return false, false

	// Class B operations: read/head object or bucket state.
	case "getobject",
		"headobject",
		"headbucket",
		"getbucketlocation",
		"getbucketencryption",
		"getbucketcors",
		"getbucketlifecycleconfiguration",
		"getobjecttagging",
		"getobjectacl",
		"getbucketacl",
		"getbucketpolicy",
		"getbucketversioning",
		"usagesummary":
		return false, true

	// All remaining state-mutating and listing actions (PutObject, UploadPart, UploadPartCopy,
	// CreateMultipartUpload, CompleteMultipartUpload, ListObjects, ListObjectsV2,
	// ListMultipartUploads, ListParts, CopyObject, ListBuckets, PutBucket, etc.) are Class A.
	default:
		return true, false
	}
}

func parseSnapshotTime(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// matchesBucketName checks whether rawBucket matches targetBucket directly or with Cloudflare R2's
// internal jurisdiction prefix (such as "eu_<bucketName>" or "fedramp_<bucketName>"; user R2 bucket
// names cannot contain underscores).
func matchesBucketName(rawBucket, targetBucket string) bool {
	raw := strings.TrimSpace(rawBucket)
	target := strings.TrimSpace(targetBucket)
	if raw == "" || target == "" {
		return false
	}
	if raw == target {
		return true
	}
	for _, jPrefix := range []string{"eu_", "fedramp_"} {
		if strings.HasPrefix(raw, jPrefix) && strings.TrimPrefix(raw, jPrefix) == target {
			return true
		}
	}
	return false
}
