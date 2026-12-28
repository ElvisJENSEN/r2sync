import { ShieldAlert } from 'lucide-react';
import type { RiskBlockedEvent } from '../types';
import {
  SAFE_CLASS_A_LIMIT_OPS,
  SAFE_CLASS_B_LIMIT_OPS,
  SAFE_STORAGE_LIMIT_BYTES,
} from '../types';
import { formatDecimalGB } from './QuotaMeters';

interface RiskAlertModalProps {
  risk: RiskBlockedEvent | null;
  onClose: () => void;
}

export function RiskAlertModal({ risk, onClose }: RiskAlertModalProps) {
  if (!risk) return null;

  const snap = risk.snapshot;
  const safeStorage = snap?.safeStorageBytes || SAFE_STORAGE_LIMIT_BYTES;
  const safeClassA = snap?.safeClassAOps || SAFE_CLASS_A_LIMIT_OPS;
  const safeClassB = snap?.safeClassBOps || SAFE_CLASS_B_LIMIT_OPS;

  return (
    <div
      role="alertdialog"
      aria-modal="true"
      aria-labelledby="risk-alert-title"
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/55 p-3 backdrop-blur-[1px]"
    >
      <div className="w-full max-w-[456px] overflow-hidden rounded-xl border-2 border-rose-500 bg-white shadow-2xl">
        {/* Red alert banner */}
        <div className="flex items-start gap-2.5 bg-rose-600 px-4 py-3 text-white">
          <ShieldAlert className="mt-0.5 h-5 w-5 shrink-0" />
          <div>
            <h2 id="risk-alert-title" className="text-sm font-bold">
              免费额度风险硬拦截：已拒绝执行
            </h2>
            <p className="mt-0.5 text-[11px] leading-snug text-rose-100">
              预估本次操作将超出 Cloudflare R2 永久免费额度 95% 安全红线。为确保
              $0 零账单，任务已中止并已自动关闭自动化开关。
            </p>
          </div>
        </div>

        {/* Exact rejection reasons */}
        <div className="space-y-3 px-4 py-3 text-xs">
          <div>
            <div className="mb-1.5 font-semibold text-rose-800">
              具体拦截原因：
            </div>
            <ul className="space-y-1 rounded-lg border border-rose-200 bg-rose-50 px-3 py-2 text-rose-900">
              {(risk.reasons && risk.reasons.length > 0
                ? risk.reasons
                : ['预估消耗超出 Cloudflare R2 免费额度 95% 安全上限']
              ).map((reason, idx) => (
                <li key={idx} className="flex items-start gap-1.5 leading-snug">
                  <span aria-hidden="true" className="select-none font-bold">
                    •
                  </span>
                  <span>{reason}</span>
                </li>
              ))}
            </ul>
          </div>

          {/* Quota breakdown table */}
          {snap && (
            <div className="overflow-hidden rounded-lg border border-slate-200 text-[11px] tabular-nums">
              <div className="grid grid-cols-4 bg-slate-100 px-2.5 py-1.5 font-semibold text-slate-700">
                <span>计费维度</span>
                <span className="text-right">当前已用</span>
                <span className="text-right">预计新增</span>
                <span className="text-right">95% 红线</span>
              </div>
              <div className="divide-y divide-slate-100 px-2.5">
                <div className="grid grid-cols-4 py-1.5 text-slate-700">
                  <span>存储容量</span>
                  <span className="text-right">
                    {formatDecimalGB(snap.usedStorageBytes)} GB
                  </span>
                  <span className="text-right font-medium text-rose-600">
                    +{formatDecimalGB(risk.estStorageDelta)} GB
                  </span>
                  <span className="text-right">
                    {formatDecimalGB(safeStorage)} GB
                  </span>
                </div>
                <div className="grid grid-cols-4 py-1.5 text-slate-700">
                  <span>A 类请求</span>
                  <span className="text-right">
                    {snap.usedClassAOps.toLocaleString()}
                  </span>
                  <span className="text-right font-medium text-rose-600">
                    +{risk.estClassADelta.toLocaleString()}
                  </span>
                  <span className="text-right">
                    {safeClassA.toLocaleString()}
                  </span>
                </div>
                <div className="grid grid-cols-4 py-1.5 text-slate-700">
                  <span>B 类请求</span>
                  <span className="text-right">
                    {snap.usedClassBOps.toLocaleString()}
                  </span>
                  <span className="text-right font-medium text-rose-600">
                    +{risk.estClassBDelta.toLocaleString()}
                  </span>
                  <span className="text-right">
                    {safeClassB.toLocaleString()}
                  </span>
                </div>
              </div>
            </div>
          )}

          <p className="text-[11px] leading-snug text-slate-500">
            处理建议：请先让下载端拉取并自动清理 R2 中已有的在途文件，或在
            Cloudflare 控制台清理桶内其他无关文件后再试。
          </p>
        </div>

        <div className="flex justify-end border-t border-slate-200 bg-slate-50 px-4 py-2.5">
          <button
            type="button"
            onClick={onClose}
            className="rounded-md bg-rose-600 px-3.5 py-1.5 text-xs font-semibold text-white shadow-xs hover:bg-rose-700"
          >
            我知道了
          </button>
        </div>
      </div>
    </div>
  );
}
