import { AlertTriangle, RefreshCw, ShieldCheck } from 'lucide-react';
import type { QuotaSnapshot } from '../types';
import {
  DECIMAL_GB,
  SAFE_CLASS_A_LIMIT_OPS,
  SAFE_CLASS_B_LIMIT_OPS,
  SAFE_STORAGE_LIMIT_BYTES,
} from '../types';

export type MeterTone = 'normal' | 'warning' | 'danger';

export function getMeterTone(used: number, safeLimit: number): MeterTone {
  if (safeLimit <= 0) return 'normal';
  const pct = (used / safeLimit) * 100;
  if (pct >= 95) return 'danger';
  if (pct >= 80) return 'warning';
  return 'normal';
}

export function formatDecimalGB(bytes: number): string {
  return (Math.max(0, bytes) / DECIMAL_GB).toFixed(2);
}

export function formatOpsWan(ops: number): string {
  const safe = Math.max(0, ops);
  if (safe === 0) return '0.00';
  return (safe / 10_000).toFixed(2);
}

interface QuotaMetersProps {
  quota: QuotaSnapshot;
  refreshing: boolean;
  configured: boolean;
  onRefresh: () => void;
}

const TONE_FILL: Record<MeterTone, string> = {
  normal: 'bg-emerald-500',
  warning: 'bg-amber-500',
  danger: 'bg-rose-500',
};

const TONE_TEXT: Record<MeterTone, string> = {
  normal: 'text-slate-700',
  warning: 'text-amber-700 font-semibold',
  danger: 'text-rose-600 font-semibold',
};

export function QuotaMeters({
  quota,
  refreshing,
  configured,
  onRefresh,
}: QuotaMetersProps) {
  const safeStorage = quota.safeStorageBytes || SAFE_STORAGE_LIMIT_BYTES;
  const safeClassA = quota.safeClassAOps || SAFE_CLASS_A_LIMIT_OPS;
  const safeClassB = quota.safeClassBOps || SAFE_CLASS_B_LIMIT_OPS;

  const storageTone = getMeterTone(quota.usedStorageBytes, safeStorage);
  const classATone = getMeterTone(quota.usedClassAOps, safeClassA);
  const classBTone = getMeterTone(quota.usedClassBOps, safeClassB);

  const storagePct = Math.min(
    100,
    Math.max(0, (quota.usedStorageBytes / safeStorage) * 100),
  );
  const classAPct = Math.min(
    100,
    Math.max(0, (quota.usedClassAOps / safeClassA) * 100),
  );
  const classBPct = Math.min(
    100,
    Math.max(0, (quota.usedClassBOps / safeClassB) * 100),
  );

  const unverifiedNotice =
    !quota.analyticsVerified
      ? quota.notice ||
        '未配置 Cloudflare Analytics API Token，仅基于当前存储桶统计请求额度'
      : quota.notice;

  return (
    <section
      aria-label="R2 免费额度仪表盘"
      className="shrink-0 border-b border-slate-200/90 bg-white px-3.5 py-2"
    >
      <div className="mb-1.5 flex items-center justify-between">
        <div className="flex items-center gap-1.5 text-[11px] font-medium text-slate-600">
          <ShieldCheck className="h-3.5 w-3.5 text-emerald-600" />
          <span>R2 免费额度安全红线 (95% 硬拦截)</span>
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={refreshing || !configured}
          aria-label="刷新额度"
          title={configured ? '实时查询 R2 存储与请求额度' : '请先完成 R2 连接配置'}
          className="inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] text-slate-500 transition-colors hover:bg-slate-100 hover:text-slate-800 disabled:cursor-not-allowed disabled:opacity-45"
        >
          <RefreshCw
            className={`h-3 w-3 ${refreshing ? 'animate-spin text-sky-600' : ''}`}
          />
          <span>刷新</span>
        </button>
      </div>

      <div className="space-y-1.5 tabular-nums">
        {/* Storage Meter */}
        <div className="grid grid-cols-[88px_1fr_104px] items-center gap-2 text-[11px]">
          <span className="truncate text-slate-600">存储空间</span>
          <div
            data-testid="quota-bar-storage"
            data-tone={storageTone}
            className="h-1.5 w-full overflow-hidden rounded-full bg-slate-100 ring-1 ring-inset ring-slate-200/70"
          >
            <div
              className={`h-full rounded-full transition-all duration-300 ${TONE_FILL[storageTone]}`}
              style={{ width: `${storagePct}%` }}
            />
          </div>
          <span
            className={`text-right ${TONE_TEXT[storageTone]}`}
            title={`${quota.usedStorageBytes.toLocaleString()} / ${safeStorage.toLocaleString()} Bytes (十进制 GB)`}
          >
            {formatDecimalGB(quota.usedStorageBytes)} / {formatDecimalGB(safeStorage)} GB
          </span>
        </div>

        {/* Class A Meter */}
        <div className="grid grid-cols-[88px_1fr_104px] items-center gap-2 text-[11px]">
          <span className="truncate text-slate-600">本月 A 类请求</span>
          <div
            data-testid="quota-bar-class-a"
            data-tone={classATone}
            className="h-1.5 w-full overflow-hidden rounded-full bg-slate-100 ring-1 ring-inset ring-slate-200/70"
          >
            <div
              className={`h-full rounded-full transition-all duration-300 ${TONE_FILL[classATone]}`}
              style={{ width: `${classAPct}%` }}
            />
          </div>
          <span
            className={`text-right ${TONE_TEXT[classATone]}`}
            title={`${quota.usedClassAOps.toLocaleString()} / ${safeClassA.toLocaleString()} 次`}
          >
            {formatOpsWan(quota.usedClassAOps)} / 95 万
          </span>
        </div>

        {/* Class B Meter */}
        <div className="grid grid-cols-[88px_1fr_104px] items-center gap-2 text-[11px]">
          <span className="truncate text-slate-600">本月 B 类请求</span>
          <div
            data-testid="quota-bar-class-b"
            data-tone={classBTone}
            className="h-1.5 w-full overflow-hidden rounded-full bg-slate-100 ring-1 ring-inset ring-slate-200/70"
          >
            <div
              className={`h-full rounded-full transition-all duration-300 ${TONE_FILL[classBTone]}`}
              style={{ width: `${classBPct}%` }}
            />
          </div>
          <span
            className={`text-right ${TONE_TEXT[classBTone]}`}
            title={`${quota.usedClassBOps.toLocaleString()} / ${safeClassB.toLocaleString()} 次`}
          >
            {formatOpsWan(quota.usedClassBOps)} / 950 万
          </span>
        </div>
      </div>

      {unverifiedNotice && (
        <div className="mt-1.5 flex items-start gap-1.5 rounded border border-amber-200/90 bg-amber-50/90 px-2 py-1 text-[11px] leading-snug text-amber-800">
          <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0 text-amber-600" />
          <span className="line-clamp-2">{unverifiedNotice}</span>
        </div>
      )}
    </section>
  );
}
