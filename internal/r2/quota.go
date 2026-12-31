package r2

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/state"
)

const (
	// MaxFreeStorageBytes is Cloudflare R2's monthly free Standard storage limit (10 decimal GB).
	MaxFreeStorageBytes int64 = 10_000_000_000
	// SafeStorageLimitBytes is the 95% hard pre-flight storage ceiling (9.50 decimal GB).
	SafeStorageLimitBytes int64 = 9_500_000_000

	// MaxFreeClassAOps is Cloudflare R2's monthly free Class A request limit (1,000,000 ops).
	MaxFreeClassAOps int64 = 1_000_000
	// SafeClassALimitOps is the 95% hard pre-flight Class A request ceiling (950,000 ops).
	SafeClassALimitOps int64 = 950_000

	// MaxFreeClassBOps is Cloudflare R2's monthly free Class B request limit (10,000,000 ops).
	MaxFreeClassBOps int64 = 10_000_000
	// SafeClassBLimitOps is the 95% hard pre-flight Class B request ceiling (9,500,000 ops).
	SafeClassBLimitOps int64 = 9_500_000

	staleMultipartMaxAge      = 2 * time.Hour
	uploadReservedDownstreamA = 4
	uploadReservedDownstreamB = 5
	uploadReservedHeadPollsB  = 60

	missingTokenNotice = "未配置 Cloudflare Analytics API Token，仅基于当前存储桶与本地/桶内账本保守统计额度"
)

// QuotaSnapshot captures current Cloudflare R2 free-tier usage against the 95% safety thresholds.
type QuotaSnapshot struct {
	UsedStorageBytes    int64        `json:"usedStorageBytes"`
	SafeStorageBytes    int64        `json:"safeStorageBytes"`
	UsedClassAOps       int64        `json:"usedClassAOps"`
	SafeClassAOps       int64        `json:"safeClassAOps"`
	UsedClassBOps       int64        `json:"usedClassBOps"`
	SafeClassBOps       int64        `json:"safeClassBOps"`
	RelayPendingObjects []ObjectMeta `json:"relayPendingObjects"`
	AnalyticsVerified   bool         `json:"analyticsVerified"`
	Notice              string       `json:"notice"`
	CheckedAt           int64        `json:"checkedAt"`
}

// QuotaExceededError indicates that executing an R2 operation is projected to cross one or more
// 95% free-tier safety thresholds and has been hard-blocked before incurring charges.
type QuotaExceededError struct {
	Reasons         []string      `json:"reasons"`
	Snapshot        QuotaSnapshot `json:"snapshot"`
	EstStorageDelta int64         `json:"estStorageDelta"`
	EstClassADelta  int64         `json:"estClassADelta"`
	EstClassBDelta  int64         `json:"estClassBDelta"`
}

func (e *QuotaExceededError) Error() string {
	if e == nil {
		return ""
	}
	if len(e.Reasons) == 0 {
		return "操作已拦截：预估将超出 Cloudflare R2 免费额度 95% 安全红线"
	}
	return "操作已拦截（超出 Cloudflare R2 免费额度 95% 安全红线）：" + strings.Join(e.Reasons, "；")
}

// QuotaGuard enforces the 9.50 GB / 95% monthly Class A & Class B free-tier pre-flight guard.
type QuotaGuard struct {
	raw       RawS3API
	tm        *TransferManager
	analytics AnalyticsAPI
	store     *state.Store
	partSize  int64
	nowFunc   func() time.Time
}

// NewQuotaGuard constructs a QuotaGuard combining live S3 bucket inspection, Cloudflare GraphQL
// analytics, bucket-shared remote ledger, and persistent local monthly usage counters.
func NewQuotaGuard(
	raw RawS3API,
	tm *TransferManager,
	analytics AnalyticsAPI,
	store *state.Store,
	partSize int64,
) *QuotaGuard {
	if raw == nil && tm != nil {
		raw = tm.Raw()
	}
	if partSize <= 0 {
		if tm != nil && !tm.fromConfigMB && tm.PartSize() > 0 {
			partSize = tm.PartSize()
		} else {
			partSize = PartSizeBytes
		}
	}
	return &QuotaGuard{
		raw:       raw,
		tm:        tm,
		analytics: analytics,
		store:     store,
		partSize:  partSize,
		nowFunc: func() time.Time {
			return time.Now().UTC()
		},
	}
}

func (g *QuotaGuard) now() time.Time {
	if g.nowFunc != nil {
		return g.nowFunc().UTC()
	}
	return time.Now().UTC()
}

func (g *QuotaGuard) rawClient() RawS3API {
	if g.raw != nil {
		return g.raw
	}
	if g.tm != nil {
		return g.tm.Raw()
	}
	return nil
}

func (g *QuotaGuard) resolvePartSizing(norm config.Config) (func(int64) int64, int64) {
	if g.partSize > 0 && g.partSize != PartSizeBytes {
		override := g.partSize
		return func(segSize int64) int64 {
			return EffectiveFixedUploadPartSize(segSize, override)
		}, override
	}
	partBytes, fixed := ResolvePartSizeConfig(norm.PartSizeMB)
	if fixed {
		return func(segSize int64) int64 {
			return EffectiveFixedUploadPartSize(segSize, partBytes)
		}, partBytes
	}
	concurrency := norm.UploadConcurrency
	return func(segSize int64) int64 {
		return EffectiveUploadPartSize(segSize, PartSizeBytes, concurrency)
	}, PartSizeBytes
}

// InspectQuota fetches current storage and Class A/B operation usage conservatively across
// Cloudflare GraphQL Analytics, live bucket scan, remote bucket ledger, and local state ledger.
// When cleanStaleMultipart is true, stale multipart uploads older than 2 hours under cfg.Prefix
// are aborted prior to listing objects.
func (g *QuotaGuard) InspectQuota(
	ctx context.Context,
	cfg config.Config,
	cleanStaleMultipart bool,
) (QuotaSnapshot, error) {
	snap, _, err := g.inspectQuota(ctx, cfg, cleanStaleMultipart)
	return snap, err
}

func (g *QuotaGuard) inspectQuota(
	ctx context.Context,
	cfg config.Config,
	cleanStaleMultipart bool,
) (QuotaSnapshot, bool, error) {
	if err := ctx.Err(); err != nil {
		return QuotaSnapshot{}, false, err
	}

	norm := cfg.Normalized()
	now := g.now()
	utcMonth := now.Format("2006-01")

	var localBefore state.UsageCounts
	if g.store != nil {
		localBefore = g.store.GetOps(utcMonth)
	}

	var (
		acct   AccountAnalytics
		notice string
	)
	if norm.CFAPIToken != "" && g.analytics != nil {
		fetched, err := g.analytics.FetchMonthlyUsage(ctx, norm.AccountID, norm.CFAPIToken, norm.BucketName, now)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return QuotaSnapshot{}, false, ctxErr
			}
			acct = AccountAnalytics{AnalyticsVerified: false}
			notice = fmt.Sprintf("Cloudflare Analytics 查询不可用（%v），已降级为当前存储桶与本地/桶内账本保守统计额度", err)
		} else {
			acct = fetched
			if strings.TrimSpace(acct.Warning) != "" {
				notice = strings.TrimSpace(acct.Warning)
			}
		}
	} else {
		acct = AccountAnalytics{AnalyticsVerified: false}
		notice = missingTokenNotice
	}

	// Fast circuit-breaker: if known monthly usage (from GraphQL Analytics and/or local ledger)
	// proves that running R2 S3 inspection calls would itself breach the 95% Class A or Class B
	// threshold, skip R2 S3 network calls.
	minInspectA := int64(1)
	if cleanStaleMultipart {
		minInspectA = 2
	}
	const minInspectB int64 = 1
	knownA := maxInt64(acct.ClassAOps, localBefore.ClassAOps)
	knownB := maxInt64(acct.ClassBOps, localBefore.ClassBOps)
	if knownA+minInspectA > SafeClassALimitOps || knownB+minInspectB > SafeClassBLimitOps {
		breakerMsg := "月度请求额度已触及 95% 安全红线，已跳过 R2 桶扫描以避免额外消耗请求额度"
		if notice == "" {
			notice = breakerMsg
		} else {
			notice = notice + "；" + breakerMsg
		}
		return QuotaSnapshot{
			UsedStorageBytes:    clampNonNegative(acct.ThisBucketGraphQLBytes) + clampNonNegative(acct.OtherBucketsBytes),
			SafeStorageBytes:    SafeStorageLimitBytes,
			UsedClassAOps:       knownA,
			SafeClassAOps:       SafeClassALimitOps,
			UsedClassBOps:       knownB,
			SafeClassBOps:       SafeClassBLimitOps,
			RelayPendingObjects: make([]ObjectMeta, 0),
			AnalyticsVerified:   acct.AnalyticsVerified,
			Notice:              notice,
			CheckedAt:           now.Unix(),
		}, true, nil
	}

	raw := g.rawClient()
	if raw == nil {
		return QuotaSnapshot{}, false, errors.New("raw S3 client is nil")
	}

	_, downloadChunkSize := g.resolvePartSizing(norm)
	var inspectA, inspectB int64
	helperTM := &TransferManager{
		raw:      raw,
		partSize: downloadChunkSize,
		onOps: func(a, b int64) {
			inspectA += a
			inspectB += b
			var before state.UsageCounts
			if g.store != nil {
				before = g.store.GetOps(utcMonth)
			}
			if g.tm != nil {
				g.tm.recordOps(a, b)
			}
			if g.store != nil {
				after := g.store.GetOps(utcMonth)
				missingA := a - (after.ClassAOps - before.ClassAOps)
				missingB := b - (after.ClassBOps - before.ClassBOps)
				if missingA < 0 {
					missingA = 0
				}
				if missingB < 0 {
					missingB = 0
				}
				if missingA > 0 || missingB > 0 {
					_, _ = g.store.AddOps(utcMonth, missingA, missingB)
				}
			}
		},
	}

	if cleanStaleMultipart {
		if _, err := helperTM.CleanupStaleMultipart(ctx, norm.Prefix, staleMultipartMaxAge); err != nil {
			return QuotaSnapshot{}, false, err
		}
	}

	allObjects, _, err := helperTM.ListObjects(ctx, "")
	if err != nil {
		return QuotaSnapshot{}, false, fmt.Errorf("list bucket objects for quota check: %w", err)
	}

	filesPrefix := norm.Prefix + "files/"
	var liveThisBucketBytes int64
	relayPending := make([]ObjectMeta, 0)
	for _, obj := range allObjects {
		if obj.Size > 0 {
			liveThisBucketBytes += obj.Size
		}
		if strings.HasPrefix(obj.Key, filesPrefix) {
			rel := strings.TrimPrefix(obj.Key, filesPrefix)
			if rel != "" && !strings.HasSuffix(rel, "/") {
				item := obj
				if logicalRel, segIdx, segTot, ok := ParseSegmentRelPath(rel); ok {
					item.RelPath = logicalRel
					item.SegmentIndex = segIdx
					item.SegmentTotal = segTot
				} else {
					item.RelPath = rel
				}
				relayPending = append(relayPending, item)
			}
		}
	}

	remoteLedger, err := helperTM.ReadRemoteLedger(ctx, norm.Prefix, utcMonth)
	if err != nil {
		return QuotaSnapshot{}, false, err
	}

	localA := inspectA
	localB := inspectB
	if g.store != nil {
		localNow := g.store.GetOps(utcMonth)
		localA = localNow.ClassAOps
		localB = localNow.ClassBOps
	}

	usedStorage := liveThisBucketBytes + clampNonNegative(acct.OtherBucketsBytes)
	usedClassA := maxInt64(acct.ClassAOps, remoteLedger.ClassAOps, localA)
	usedClassB := maxInt64(acct.ClassBOps, remoteLedger.ClassBOps, localB)

	return QuotaSnapshot{
		UsedStorageBytes:    usedStorage,
		SafeStorageBytes:    SafeStorageLimitBytes,
		UsedClassAOps:       usedClassA,
		SafeClassAOps:       SafeClassALimitOps,
		UsedClassBOps:       usedClassB,
		SafeClassBOps:       SafeClassBLimitOps,
		RelayPendingObjects: relayPending,
		AnalyticsVerified:   acct.AnalyticsVerified,
		Notice:              notice,
		CheckedAt:           now.Unix(),
	}, false, nil
}

// PreFlightUpload cleans stale >2h multipart uploads, inspects current usage, estimates full
// end-to-end relay storage + Class A + Class B deltas for fileSize, and returns *QuotaExceededError
// if any dimension would exceed its 95% free-tier threshold.
func (g *QuotaGuard) PreFlightUpload(
	ctx context.Context,
	cfg config.Config,
	fileSize int64,
) (QuotaSnapshot, error) {
	return g.PreFlightUploadSegments(ctx, cfg, fileSize, []int64{fileSize})
}

// PreFlightUploadSegments validates that currentSegSize fits under the 9.50 GB storage ceiling
// while summing Class A and Class B operation deltas across all remaining segments (including
// per-segment pre-flight checks for subsequent segments) against the 95% monthly caps.
func (g *QuotaGuard) PreFlightUploadSegments(
	ctx context.Context,
	cfg config.Config,
	currentSegSize int64,
	remainingSegSizes []int64,
) (QuotaSnapshot, error) {
	if currentSegSize < 0 {
		return QuotaSnapshot{}, fmt.Errorf("invalid negative file size %d", currentSegSize)
	}
	if len(remainingSegSizes) == 0 {
		remainingSegSizes = []int64{currentSegSize}
	}
	for _, segSize := range remainingSegSizes {
		if segSize < 0 {
			return QuotaSnapshot{}, fmt.Errorf("invalid negative segment size %d", segSize)
		}
	}

	snap, err := g.InspectQuota(ctx, cfg, true)
	if err != nil {
		return QuotaSnapshot{}, err
	}

	norm := cfg.Normalized()
	uploadPartSizeFn, downloadChunkSize := g.resolvePartSizing(norm)
	estS := currentSegSize
	var estA, estB int64
	for idx, segSize := range remainingSegSizes {
		effPart := uploadPartSizeFn(segSize)
		var uploadA int64
		if segSize <= effPart {
			uploadA = 1
		} else {
			uploadA = 2 + ceilDiv(segSize, effPart)
		}
		estA += uploadA + uploadReservedDownstreamA

		downloadChunks := int64(1)
		if segSize > 0 {
			downloadChunks = ceilDiv(segSize, downloadChunkSize)
		}
		estB += downloadChunks + uploadReservedHeadPollsB + uploadReservedDownstreamB

		// Each subsequent segment runs its own pre-flight check (ListMultipart + ListObjects + ReadRemoteLedger).
		if idx > 0 {
			estA += 2
			estB += 1
		}
	}

	var reasons []string
	if snap.UsedStorageBytes+estS > SafeStorageLimitBytes {
		reasons = append(reasons, formatStorageRiskReason(snap.UsedStorageBytes, estS))
	}
	if snap.UsedClassAOps+estA > SafeClassALimitOps {
		reasons = append(reasons, formatClassARiskReason(snap.UsedClassAOps, estA))
	}
	if snap.UsedClassBOps+estB > SafeClassBLimitOps {
		reasons = append(reasons, formatClassBRiskReason(snap.UsedClassBOps, estB))
	}

	if len(reasons) > 0 {
		return snap, &QuotaExceededError{
			Reasons:         reasons,
			Snapshot:        snap,
			EstStorageDelta: estS,
			EstClassADelta:  estA,
			EstClassBDelta:  estB,
		}
	}
	return snap, nil
}

// PreFlightDownload inspects current usage and pending relay objects under <prefix>files/,
// estimates Class A and Class B download costs (allowing downloads even when storage > 9.50 GB so
// the downloader can drain and delete R2 objects), and returns *QuotaExceededError if Class A or
// Class B operations would exceed the 95% threshold.
func (g *QuotaGuard) PreFlightDownload(
	ctx context.Context,
	cfg config.Config,
) (QuotaSnapshot, []ObjectMeta, error) {
	snap, skippedByBreaker, err := g.inspectQuota(ctx, cfg, false)
	if err != nil {
		return QuotaSnapshot{}, nil, err
	}

	norm := cfg.Normalized()
	_, downloadChunkSize := g.resolvePartSizing(norm)

	const estS int64 = 0
	var (
		estA     int64
		estB     int64
		chunkSum int64
	)
	pendingCount := int64(len(snap.RelayPendingObjects))
	for _, obj := range snap.RelayPendingObjects {
		chunks := int64(1)
		if obj.Size > 0 {
			chunks = ceilDiv(obj.Size, downloadChunkSize)
		}
		chunkSum += chunks
	}
	if pendingCount > 0 {
		// Per pending object: syncRemoteLedger (1 A + 1 B) + HeadObject (1 B) + chunks (B);
		// plus trailing InspectQuota (1 A + 1 B). Note: pre-flight inspectQuota ops are
		// already recorded in snap.UsedClassAOps / snap.UsedClassBOps.
		estA = pendingCount + 1
		estB = chunkSum + 2*pendingCount + 1
	} else if skippedByBreaker {
		estA = 1
		estB = 1
	}

	var reasons []string
	if snap.UsedClassAOps+estA > SafeClassALimitOps {
		reasons = append(reasons, formatClassARiskReason(snap.UsedClassAOps, estA))
	}
	if snap.UsedClassBOps+estB > SafeClassBLimitOps {
		reasons = append(reasons, formatClassBRiskReason(snap.UsedClassBOps, estB))
	}

	if len(reasons) > 0 {
		return snap, nil, &QuotaExceededError{
			Reasons:         reasons,
			Snapshot:        snap,
			EstStorageDelta: estS,
			EstClassADelta:  estA,
			EstClassBDelta:  estB,
		}
	}

	objs := make([]ObjectMeta, len(snap.RelayPendingObjects))
	copy(objs, snap.RelayPendingObjects)
	return snap, objs, nil
}

// PreFlightHeadPoll checks locally tracked monthly operation counts before issuing a 1-op Class B
// HeadObject relay confirmation poll, returning *QuotaExceededError without hitting R2 if polling
// would exceed the 95% Class B (or Class A) threshold.
func (g *QuotaGuard) PreFlightHeadPoll(ctx context.Context, _ config.Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.store == nil {
		return nil
	}

	now := g.now()
	utcMonth := now.Format("2006-01")
	usage := g.store.GetOps(utcMonth)

	const estB int64 = 1
	var reasons []string
	if usage.ClassAOps > SafeClassALimitOps {
		reasons = append(reasons, formatClassARiskReason(usage.ClassAOps, 0))
	}
	if usage.ClassBOps+estB > SafeClassBLimitOps {
		reasons = append(reasons, formatClassBRiskReason(usage.ClassBOps, estB))
	}
	if len(reasons) == 0 {
		return nil
	}

	snap := QuotaSnapshot{
		SafeStorageBytes:    SafeStorageLimitBytes,
		UsedClassAOps:       usage.ClassAOps,
		SafeClassAOps:       SafeClassALimitOps,
		UsedClassBOps:       usage.ClassBOps,
		SafeClassBOps:       SafeClassBLimitOps,
		RelayPendingObjects: make([]ObjectMeta, 0),
		CheckedAt:           now.Unix(),
	}
	return &QuotaExceededError{
		Reasons:         reasons,
		Snapshot:        snap,
		EstStorageDelta: 0,
		EstClassADelta:  0,
		EstClassBDelta:  estB,
	}
}

func formatStorageRiskReason(usedBytes, deltaBytes int64) string {
	return fmt.Sprintf(
		"标准存储空间存在超免费额度风险：当前已用 %s + 本次预计新增 %s = %s，超过 9.50 GB（95%% 安全上限，月免费额度 10.00 GB）；建议先在下载端拉取并清理 R2 中转文件后再试",
		formatDecimalGB(usedBytes),
		formatDecimalGB(deltaBytes),
		formatDecimalGB(usedBytes+deltaBytes),
	)
}

func formatClassARiskReason(usedOps, deltaOps int64) string {
	return fmt.Sprintf(
		"本月 A 类操作请求存在超免费额度风险：当前已用 %d 次 + 本次预计消耗 %d 次 = %d 次，超过 %d 次（95%% 安全上限，月免费额度 %d 次）；建议暂停自动同步并等待下月 UTC 1 日额度重置",
		usedOps,
		deltaOps,
		usedOps+deltaOps,
		SafeClassALimitOps,
		MaxFreeClassAOps,
	)
}

func formatClassBRiskReason(usedOps, deltaOps int64) string {
	return fmt.Sprintf(
		"本月 B 类操作请求存在超免费额度风险：当前已用 %d 次 + 本次预计消耗 %d 次 = %d 次，超过 %d 次（95%% 安全上限，月免费额度 %d 次）；建议调低轮询频率或等待下月 UTC 1 日额度重置",
		usedOps,
		deltaOps,
		usedOps+deltaOps,
		SafeClassBLimitOps,
		MaxFreeClassBOps,
	)
}

func formatDecimalGB(bytes int64) string {
	return fmt.Sprintf("%.2f GB", float64(bytes)/1_000_000_000.0)
}

func ceilDiv(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	q := a / b
	if a%b != 0 {
		q++
	}
	return q
}

func clampNonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func maxInt64(vals ...int64) int64 {
	var m int64
	for _, v := range vals {
		if v > m {
			m = v
		}
	}
	return m
}
