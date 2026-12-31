import { CheckCircle2, Loader2, OctagonAlert, XCircle } from 'lucide-react';
import type { Role, TaskPhase, TaskProgress } from '../types';
import { DECIMAL_GB } from '../types';

export function formatTransferBytes(bytes: number): string {
  const b = Math.max(0, bytes);
  if (b >= DECIMAL_GB) {
    return `${(b / DECIMAL_GB).toFixed(2)} GB`;
  }
  if (b >= 1_000_000) {
    return `${(b / 1_000_000).toFixed(1)} MB`;
  }
  if (b >= 1_000) {
    return `${(b / 1_000).toFixed(1)} KB`;
  }
  return `${b} B`;
}

export function formatSpeedMBps(speedBps: number): string {
  if (speedBps <= 0) return '0.0 MB/s';
  return `${(speedBps / (1024 * 1024)).toFixed(1)} MB/s`;
}

interface StepDef {
  id: string;
  label: string;
}

const UPLOADER_STEPS: StepDef[] = [
  { id: 'prepare', label: '① 校验准备' },
  { id: 'upload', label: '② 分片上传中' },
  { id: 'wait', label: '③ 等待异地接收清理' },
  { id: 'done', label: '④ 完成' },
];

const DOWNLOADER_STEPS: StepDef[] = [
  { id: 'download', label: '① 分块下载中' },
  { id: 'verify', label: '② 校验与清理 R2' },
];

function resolveUploaderStepIndex(phase: TaskPhase): number {
  switch (phase) {
    case 'preflight':
    case 'hashing':
      return 0;
    case 'uploading':
      return 1;
    case 'waiting_remote':
      return 2;
    case 'completed':
      return 3;
    default:
      return -1;
  }
}

function resolveDownloaderStepIndex(phase: TaskPhase): number {
  switch (phase) {
    case 'preflight':
    case 'downloading':
      return 0;
    case 'verifying_cleaning':
      return 1;
    case 'completed':
      return 2;
    default:
      return -1;
  }
}

interface TaskProgressCardProps {
  role: Role;
  progress: TaskProgress;
  onCancel: () => void;
}

export function TaskProgressCard({
  role,
  progress,
  onCancel,
}: TaskProgressCardProps) {
  const effectiveRole: Role = progress.active ? progress.role : role;
  const steps =
    effectiveRole === 'uploader' ? UPLOADER_STEPS : DOWNLOADER_STEPS;
  const activeStepIdx =
    effectiveRole === 'uploader'
      ? resolveUploaderStepIndex(progress.phase)
      : resolveDownloaderStepIndex(progress.phase);

  const pct =
    progress.bytesTotal > 0
      ? Math.min(
          100,
          Math.max(0, (progress.bytesDone / progress.bytesTotal) * 100),
        )
      : progress.phase === 'completed'
        ? 100
        : 0;

  const isError = progress.phase === 'error';
  const isCompleted = !progress.active && progress.phase === 'completed';

  return (
    <section
      data-testid="task-progress-card"
      className={`mx-3.5 mt-2.5 shrink-0 rounded-lg border px-3 py-2.5 shadow-sm transition-colors ${
        isError
          ? 'border-rose-200 bg-rose-50/70'
          : progress.active
            ? 'border-sky-200 bg-sky-50/50'
            : isCompleted
              ? 'border-emerald-200 bg-emerald-50/40'
              : 'border-slate-200 bg-white'
      }`}
    >
      {/* Stepper pills */}
      <div className="flex flex-wrap items-center gap-1">
        {steps.map((step, idx) => {
          const isStepDone =
            progress.phase === 'completed' ||
            (activeStepIdx > idx && activeStepIdx >= 0);
          const isStepCurrent =
            progress.active && activeStepIdx === idx && !isError;

          return (
            <span
              key={step.id}
              className={`inline-flex items-center rounded px-1.5 py-0.5 text-[10.5px] font-medium leading-none transition-colors ${
                isStepCurrent
                  ? 'bg-sky-600 text-white shadow-sm'
                  : isStepDone
                    ? 'bg-emerald-100 text-emerald-800'
                    : 'bg-slate-100 text-slate-500'
              }`}
            >
              {step.label}
            </span>
          );
        })}
      </div>

      {/* Active / Completed / Error / Idle detail row */}
      {progress.active || isCompleted || isError ? (
        <div className="mt-2 space-y-1.5">
          <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1">
            <div className="flex min-w-[120px] flex-1 items-center gap-1.5">
              {progress.active ? (
                <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin text-sky-600" />
              ) : isError ? (
                <OctagonAlert className="h-3.5 w-3.5 shrink-0 text-rose-600" />
              ) : (
                <CheckCircle2 className="h-3.5 w-3.5 shrink-0 text-emerald-600" />
              )}
              <span
                className="truncate text-xs font-semibold text-slate-800"
                title={progress.currentFile || progress.message}
              >
                {progress.currentFile || progress.message || '准备就绪'}
              </span>
            </div>

            <div className="flex shrink-0 flex-wrap items-center gap-1">
              {progress.segmentTotal >= 2 && progress.segmentIndex > 0 && (
                <span
                  data-testid="segment-badge"
                  className="rounded bg-indigo-100 px-1.5 py-0.5 text-[10.5px] font-medium text-indigo-700 tabular-nums"
                >
                  分段 {progress.segmentIndex}/{progress.segmentTotal}
                </span>
              )}
              {progress.active &&
                progress.phase === 'uploading' &&
                progress.uploadThreads > 0 && (
                  <span
                    data-testid="threads-badge"
                    className="rounded bg-sky-100 px-1.5 py-0.5 text-[10.5px] font-medium text-sky-700 tabular-nums"
                  >
                    {progress.uploadThreads} 线程
                  </span>
                )}
              {progress.queueRemaining > 0 && (
                <span className="rounded bg-slate-200/80 px-1.5 py-0.5 text-[10.5px] font-medium text-slate-700 tabular-nums">
                  队列剩余 {progress.queueRemaining}
                </span>
              )}
              {progress.active && (
                <button
                  type="button"
                  onClick={onCancel}
                  className="inline-flex items-center gap-0.5 rounded border border-rose-200 bg-white px-1.5 py-0.5 text-[11px] font-medium text-rose-600 transition-colors hover:bg-rose-50"
                >
                  <XCircle className="h-3 w-3" />
                  <span>取消</span>
                </button>
              )}
            </div>
          </div>

          {/* Byte progress bar */}
          {(progress.active || isCompleted) && (
            <>
              <div className="h-1.5 w-full overflow-hidden rounded-full bg-slate-200/80">
                <div
                  className={`h-full rounded-full transition-all duration-200 ${
                    isCompleted
                      ? 'bg-emerald-500'
                      : progress.phase === 'waiting_remote'
                        ? 'bg-indigo-500 animate-pulse'
                        : 'bg-sky-600'
                  }`}
                  style={{
                    width: `${
                      progress.phase === 'waiting_remote' ? 100 : pct
                    }%`,
                  }}
                />
              </div>

              <div className="flex items-center justify-between text-[11px] text-slate-600 tabular-nums">
                <span className="truncate pr-2">
                  {progress.message ||
                    (progress.phase === 'waiting_remote'
                      ? '已上传至 R2，等待异地下载校验并清理...'
                      : '传输中')}
                </span>
                <span className="shrink-0 font-medium text-slate-700">
                  {progress.bytesTotal > 0
                    ? `${formatTransferBytes(progress.bytesDone)} / ${formatTransferBytes(progress.bytesTotal)} (${pct.toFixed(0)}%)`
                    : ''}
                  {progress.active &&
                  (progress.phase === 'uploading' ||
                    progress.phase === 'downloading' ||
                    progress.phase === 'hashing' ||
                    progress.phase === 'verifying_cleaning')
                    ? ` · ${formatSpeedMBps(progress.speedBps)}`
                    : ''}
                </span>
              </div>
            </>
          )}

          {isError && (
            <p className="text-[11px] leading-snug text-rose-700">
              {progress.lastError || progress.message}
            </p>
          )}
        </div>
      ) : (
        <div className="mt-1.5 flex items-center justify-between text-[11px] text-slate-500">
          <span>
            {effectiveRole === 'uploader'
              ? '空闲中 · 单文件端到端接力（传完并确认异地清理后再传下一个）'
              : '空闲中 · 下载校验 SHA-256 通过后立即从 R2 删除释放空间'}
          </span>
        </div>
      )}
    </section>
  );
}
