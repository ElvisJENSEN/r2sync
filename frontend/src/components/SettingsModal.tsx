import {
  AlertTriangle,
  ArrowUpCircle,
  CheckCircle2,
  ExternalLink,
  Eye,
  EyeOff,
  FolderOpen,
  Loader2,
  RefreshCw,
  X,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import { bridge } from '../bridge';
import {
  MAX_PART_SIZE_MB,
  MIN_PART_SIZE_MB,
  PART_SIZE_PRESETS_MB,
  type Config,
  type QuotaSnapshot,
  type UpdateStatus,
} from '../types';
import { formatDecimalGB, formatOpsWan } from './QuotaMeters';
import { formatTransferBytes } from './TaskProgressCard';

const CONCURRENCY_OPTIONS = Array.from({ length: 16 }, (_, idx) => idx + 1);
const PART_SIZE_VALIDATION_ERROR =
  '自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）';

function getUpdateStatusSummary(
  status: UpdateStatus,
  appVersion: string,
): { label: string; toneClass: string } {
  switch (status.state) {
    case 'checking':
      return {
        label: '正在检查 GitHub Releases 最新版本...',
        toneClass: 'text-sky-700',
      };
    case 'up_to_date':
      return {
        label: `已是最新版本 (${status.currentVersion || appVersion})`,
        toneClass: 'text-emerald-700',
      };
    case 'available':
      return {
        label: `发现新版本 ${status.latestVersion || ''}${status.assetName ? ` · ${status.assetName}` : ''}`,
        toneClass: 'text-sky-700',
      };
    case 'downloading':
      return {
        label: `正在下载更新包 ${status.assetName || ''}`,
        toneClass: 'text-sky-700',
      };
    case 'waiting_idle':
      return {
        label: '已校验完成，等待当前同步任务结束后自动更新',
        toneClass: 'text-amber-800',
      };
    case 'applying':
      return {
        label: '正在应用更新并准备重启...',
        toneClass: 'text-sky-700',
      };
    case 'manual_required':
      return {
        label: '当前平台需手动下载更新',
        toneClass: 'text-amber-800',
      };
    case 'error':
      return {
        label: '更新操作失败',
        toneClass: 'text-rose-700',
      };
    default:
      return {
        label: '尚未检查更新',
        toneClass: 'text-slate-500',
      };
  }
}

interface SettingsModalProps {
  open: boolean;
  initialConfig: Config;
  appVersion: string;
  updateStatus: UpdateStatus;
  onClose: () => void;
  onSelectDirectory: () => Promise<string>;
  onTestConnection: (cfg: Config) => Promise<QuotaSnapshot>;
  onSave: (cfg: Config) => Promise<void>;
  onCheckUpdate: () => Promise<UpdateStatus>;
  onApplyUpdate: () => Promise<UpdateStatus>;
}

export function SettingsModal({
  open,
  initialConfig,
  appVersion,
  updateStatus,
  onClose,
  onSelectDirectory,
  onTestConnection,
  onSave,
  onCheckUpdate,
  onApplyUpdate,
}: SettingsModalProps) {
  const [draft, setDraft] = useState<Config>(initialConfig);
  const [partSizeMode, setPartSizeMode] = useState<'auto' | 'custom'>(
    initialConfig.partSizeMb > 0 ? 'custom' : 'auto',
  );
  const [customPartSizeInput, setCustomPartSizeInput] = useState<string>(
    initialConfig.partSizeMb > 0 ? String(initialConfig.partSizeMb) : '64',
  );
  const [showSecret, setShowSecret] = useState(false);
  const [showToken, setShowToken] = useState(false);
  const [testing, setTesting] = useState(false);
  const [saving, setSaving] = useState(false);
  const [checkingUpdate, setCheckingUpdate] = useState(false);
  const [applyingUpdate, setApplyingUpdate] = useState(false);
  const [testResult, setTestResult] = useState<QuotaSnapshot | null>(null);
  const [errorMsg, setErrorMsg] = useState('');
  const [updateError, setUpdateError] = useState('');

  useEffect(() => {
    if (open) {
      setDraft(initialConfig);
      setPartSizeMode(initialConfig.partSizeMb > 0 ? 'custom' : 'auto');
      setCustomPartSizeInput(
        initialConfig.partSizeMb > 0 ? String(initialConfig.partSizeMb) : '64',
      );
      setTestResult(null);
      setErrorMsg('');
      setUpdateError('');
    }
  }, [open, initialConfig]);

  if (!open) return null;

  function resolveDraftWithPartSize(): { cfg: Config; error: string | null } {
    if (partSizeMode === 'auto') {
      return {
        cfg: { ...draft, partSizeMb: 0 },
        error: null,
      };
    }

    const trimmed = customPartSizeInput.trim();
    if (!/^\d+$/.test(trimmed)) {
      return { cfg: draft, error: PART_SIZE_VALIDATION_ERROR };
    }
    const val = Number(trimmed);
    if (
      !Number.isSafeInteger(val) ||
      val < MIN_PART_SIZE_MB ||
      val > MAX_PART_SIZE_MB
    ) {
      return { cfg: draft, error: PART_SIZE_VALIDATION_ERROR };
    }

    return {
      cfg: { ...draft, partSizeMb: val },
      error: null,
    };
  }

  async function handlePickFolder() {
    try {
      const picked = await onSelectDirectory();
      if (picked) {
        setDraft((prev) => ({ ...prev, syncDir: picked }));
      }
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleTest() {
    const { cfg, error } = resolveDraftWithPartSize();
    if (error) {
      setTestResult(null);
      setErrorMsg(error);
      return;
    }

    setDraft(cfg);
    setTesting(true);
    setErrorMsg('');
    setTestResult(null);
    try {
      const snap = await onTestConnection(cfg);
      setTestResult(snap);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setTesting(false);
    }
  }

  async function handleSave(e: React.FormEvent) {
    e.preventDefault();
    const { cfg, error } = resolveDraftWithPartSize();
    if (error) {
      setErrorMsg(error);
      return;
    }

    setDraft(cfg);
    setSaving(true);
    setErrorMsg('');
    try {
      await onSave(cfg);
      onClose();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  }

  async function handleCheckUpdate() {
    setCheckingUpdate(true);
    setUpdateError('');
    try {
      await onCheckUpdate();
    } catch (err) {
      setUpdateError(err instanceof Error ? err.message : String(err));
    } finally {
      setCheckingUpdate(false);
    }
  }

  async function handleApplyUpdate() {
    setApplyingUpdate(true);
    setUpdateError('');
    try {
      await onApplyUpdate();
    } catch (err) {
      setUpdateError(err instanceof Error ? err.message : String(err));
    } finally {
      setApplyingUpdate(false);
    }
  }

  const updateSummary = getUpdateStatusSummary(updateStatus, appVersion);
  const isUpdateBusy =
    checkingUpdate ||
    applyingUpdate ||
    updateStatus.state === 'checking' ||
    updateStatus.state === 'downloading' ||
    updateStatus.state === 'applying';
  const canApplyUpdate =
    updateStatus.state === 'available' ||
    (updateStatus.state === 'error' && Boolean(updateStatus.latestVersion));
  const safeReleaseUrl = /^https?:\/\//i.test(updateStatus.releaseUrl)
    ? updateStatus.releaseUrl
    : '';
  const downloadPct =
    updateStatus.totalBytes > 0
      ? Math.min(
          100,
          Math.max(
            0,
            (updateStatus.downloadedBytes / updateStatus.totalBytes) * 100,
          ),
        )
      : 0;

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label="连接与目录设置"
      className="fixed inset-0 z-40 flex items-center justify-center bg-slate-900/45 p-3 backdrop-blur-[1px]"
    >
      <form
        onSubmit={handleSave}
        className="flex max-h-full w-full max-w-[468px] flex-col overflow-hidden rounded-xl border border-slate-200 bg-white shadow-xl"
      >
        {/* Header */}
        <div className="flex shrink-0 items-center justify-between border-b border-slate-200 px-4 py-2.5">
          <h2 className="text-sm font-semibold text-slate-900">
            Cloudflare R2 与本地目录设置
          </h2>
          <button
            type="button"
            onClick={onClose}
            aria-label="关闭设置"
            className="rounded p-1 text-slate-400 hover:bg-slate-100 hover:text-slate-700"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        {/* Scrollable body */}
        <div className="min-h-0 flex-1 space-y-2.5 overflow-y-auto px-4 py-3 text-xs">
          {/* Role */}
          <div>
            <label className="mb-1 block font-medium text-slate-700">
              当前端角色
            </label>
            <div className="grid grid-cols-2 gap-1.5 rounded-lg bg-slate-100 p-1">
              <button
                type="button"
                onClick={() => setDraft((p) => ({ ...p, role: 'uploader' }))}
                className={`rounded-md py-1.5 font-medium transition-colors ${
                  draft.role === 'uploader'
                    ? 'bg-white text-slate-900 shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                上传端（发送至 R2）
              </button>
              <button
                type="button"
                onClick={() => setDraft((p) => ({ ...p, role: 'downloader' }))}
                className={`rounded-md py-1.5 font-medium transition-colors ${
                  draft.role === 'downloader'
                    ? 'bg-white text-slate-900 shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                下载端（接收并清理 R2）
              </button>
            </div>
          </div>

          {/* Local SyncDir */}
          <div>
            <label
              htmlFor="cfg-syncdir"
              className="mb-1 block font-medium text-slate-700"
            >
              本地同步目录 <span className="text-rose-500">*</span>
            </label>
            <div className="flex gap-1.5">
              <input
                id="cfg-syncdir"
                type="text"
                value={draft.syncDir}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, syncDir: e.target.value }))
                }
                placeholder="/path/to/sync-folder"
                className="min-w-0 flex-1 rounded-md border border-slate-300 px-2.5 py-1.5 text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
              <button
                type="button"
                onClick={handlePickFolder}
                className="inline-flex shrink-0 items-center gap-1 rounded-md border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-medium text-slate-700 hover:bg-slate-100"
              >
                <FolderOpen className="h-3.5 w-3.5" />
                <span>浏览</span>
              </button>
            </div>
          </div>

          {/* Account ID & Bucket */}
          <div className="grid grid-cols-2 gap-2">
            <div>
              <label
                htmlFor="cfg-account"
                className="mb-1 block font-medium text-slate-700"
              >
                Account ID <span className="text-rose-500">*</span>
              </label>
              <input
                id="cfg-account"
                type="text"
                value={draft.accountId}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, accountId: e.target.value }))
                }
                placeholder="Cloudflare 账号 ID"
                className="w-full rounded-md border border-slate-300 px-2.5 py-1.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
            </div>

            <div>
              <label
                htmlFor="cfg-bucket"
                className="mb-1 block font-medium text-slate-700"
              >
                Bucket Name <span className="text-rose-500">*</span>
              </label>
              <input
                id="cfg-bucket"
                type="text"
                value={draft.bucketName}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, bucketName: e.target.value }))
                }
                placeholder="例如 relay-bucket"
                className="w-full rounded-md border border-slate-300 px-2.5 py-1.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
            </div>
          </div>

          {/* Access Key ID */}
          <div>
            <label
              htmlFor="cfg-ak"
              className="mb-1 block font-medium text-slate-700"
            >
              R2 Access Key ID <span className="text-rose-500">*</span>
            </label>
            <input
              id="cfg-ak"
              type="text"
              value={draft.accessKeyId}
              onChange={(e) =>
                setDraft((p) => ({ ...p, accessKeyId: e.target.value }))
              }
              placeholder="S3 兼容读写 Access Key ID"
              className="w-full rounded-md border border-slate-300 px-2.5 py-1.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
            />
          </div>

          {/* Secret Access Key */}
          <div>
            <label
              htmlFor="cfg-sk"
              className="mb-1 block font-medium text-slate-700"
            >
              R2 Secret Access Key <span className="text-rose-500">*</span>
            </label>
            <div className="relative">
              <input
                id="cfg-sk"
                type={showSecret ? 'text' : 'password'}
                value={draft.secretAccessKey}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, secretAccessKey: e.target.value }))
                }
                placeholder="S3 兼容读写 Secret Access Key"
                className="w-full rounded-md border border-slate-300 py-1.5 pr-8 pl-2.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
              <button
                type="button"
                onClick={() => setShowSecret((v) => !v)}
                aria-label={showSecret ? '隐藏密钥' : '显示密钥'}
                className="absolute inset-y-0 right-2 flex items-center text-slate-400 hover:text-slate-600"
              >
                {showSecret ? (
                  <EyeOff className="h-3.5 w-3.5" />
                ) : (
                  <Eye className="h-3.5 w-3.5" />
                )}
              </button>
            </div>
          </div>

          {/* Prefix & Upload Concurrency */}
          <div className="grid grid-cols-2 gap-2">
            <div>
              <label
                htmlFor="cfg-prefix"
                className="mb-1 block font-medium text-slate-700"
              >
                中转对象前缀 (Prefix)
              </label>
              <input
                id="cfg-prefix"
                type="text"
                value={draft.prefix}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, prefix: e.target.value }))
                }
                placeholder="sync-relay/"
                className="w-full rounded-md border border-slate-300 px-2.5 py-1.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
            </div>

            <div>
              <label
                htmlFor="cfg-upload-concurrency"
                className="mb-1 block font-medium text-slate-700"
              >
                单文件上传并发线程数
              </label>
              <select
                id="cfg-upload-concurrency"
                aria-label="单文件上传并发线程数"
                value={draft.uploadConcurrency || 8}
                onChange={(e) =>
                  setDraft((p) => ({
                    ...p,
                    uploadConcurrency: Number(e.target.value),
                  }))
                }
                className="w-full rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-800 focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500 tabular-nums"
              >
                {CONCURRENCY_OPTIONS.map((n) => (
                  <option key={n} value={n}>
                    {n === 8 ? '8 线程（默认推荐）' : `${n} 线程`}
                  </option>
                ))}
              </select>
            </div>
          </div>

          {/* Transfer Part Size (Upload / Download) */}
          <div className="space-y-1.5">
            <label
              htmlFor="cfg-part-size-mode"
              className="block font-medium text-slate-700"
            >
              传输分片大小（上传 / 下载）
            </label>
            <div className="flex items-center gap-2">
              <select
                id="cfg-part-size-mode"
                aria-label="传输分片模式"
                value={partSizeMode}
                onChange={(e) => {
                  const nextMode = e.target.value as 'auto' | 'custom';
                  setPartSizeMode(nextMode);
                  if (nextMode === 'custom') {
                    setCustomPartSizeInput('64');
                  } else {
                    setDraft((p) => ({ ...p, partSizeMb: 0 }));
                  }
                  if (errorMsg === PART_SIZE_VALIDATION_ERROR) {
                    setErrorMsg('');
                  }
                }}
                className="min-w-0 flex-1 rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-800 focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              >
                <option value="auto">自动（默认 16~64 MiB）</option>
                <option value="custom">自定义（5~512 MiB）</option>
              </select>

              {partSizeMode === 'custom' && (
                <div className="relative w-28 shrink-0">
                  <input
                    id="cfg-part-size-custom"
                    type="text"
                    inputMode="numeric"
                    aria-label="自定义分片大小 (MiB)"
                    value={customPartSizeInput}
                    onChange={(e) => {
                      setCustomPartSizeInput(e.target.value);
                      if (errorMsg === PART_SIZE_VALIDATION_ERROR) {
                        setErrorMsg('');
                      }
                    }}
                    placeholder="5~512"
                    className="w-full rounded-md border border-slate-300 py-1.5 pr-9 pl-2.5 font-mono text-xs text-slate-900 focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500 tabular-nums"
                  />
                  <span className="pointer-events-none absolute inset-y-0 right-2.5 flex items-center font-mono text-[11px] text-slate-400">
                    MiB
                  </span>
                </div>
              )}
            </div>

            {partSizeMode === 'custom' && (
              <div className="grid grid-cols-6 gap-1">
                {PART_SIZE_PRESETS_MB.map((preset) => {
                  const isSelected =
                    customPartSizeInput.trim() === String(preset);
                  return (
                    <button
                      key={preset}
                      type="button"
                      onClick={() => {
                        setCustomPartSizeInput(String(preset));
                        if (errorMsg === PART_SIZE_VALIDATION_ERROR) {
                          setErrorMsg('');
                        }
                      }}
                      className={`rounded border px-1 py-1 font-mono text-[11px] font-medium transition-colors tabular-nums ${
                        isSelected
                          ? 'border-sky-500 bg-sky-50 text-sky-700'
                          : 'border-slate-200 bg-slate-50 text-slate-600 hover:bg-slate-100 hover:text-slate-900'
                      }`}
                    >
                      {preset} MiB
                    </button>
                  );
                })}
              </div>
            )}
          </div>

          {/* Cloudflare Analytics API Token */}
          <div>
            <label
              htmlFor="cfg-token"
              className="mb-1 block font-medium text-slate-700"
            >
              Cloudflare API Token（推荐 · Account Analytics: Read）
            </label>
            <div className="relative">
              <input
                id="cfg-token"
                type={showToken ? 'text' : 'password'}
                value={draft.cfApiToken}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, cfApiToken: e.target.value }))
                }
                placeholder="用于查询账号级当月真实 A/B 类请求数与全桶容量"
                className="w-full rounded-md border border-slate-300 py-1.5 pr-8 pl-2.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
              <button
                type="button"
                onClick={() => setShowToken((v) => !v)}
                aria-label={showToken ? '隐藏 Token' : '显示 Token'}
                className="absolute inset-y-0 right-2 flex items-center text-slate-400 hover:text-slate-600"
              >
                {showToken ? (
                  <EyeOff className="h-3.5 w-3.5" />
                ) : (
                  <Eye className="h-3.5 w-3.5" />
                )}
              </button>
            </div>
          </div>

          {/* Version & Auto-Update */}
          <div className="space-y-2 rounded-lg border border-slate-200 bg-slate-50/70 p-2.5">
            <div className="flex items-center justify-between gap-2">
              <span className="font-semibold text-slate-800">
                版本与自动更新
              </span>
              <span className="rounded bg-white px-1.5 py-0.5 font-mono text-[10.5px] font-medium text-slate-600 ring-1 ring-inset ring-slate-200 tabular-nums">
                {appVersion}
              </span>
            </div>

            <div>
              <label
                htmlFor="cfg-github-repo"
                className="mb-1 block font-medium text-slate-700"
              >
                GitHub 仓库
              </label>
              <input
                id="cfg-github-repo"
                type="text"
                value={draft.githubRepo}
                onChange={(e) =>
                  setDraft((p) => ({ ...p, githubRepo: e.target.value }))
                }
                placeholder="ElvisJENSEN/r2sync"
                className="w-full rounded-md border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs focus:border-sky-500 focus:outline-none focus:ring-1 focus:ring-sky-500"
              />
            </div>

            <div className="flex items-center justify-between gap-2">
              <span className="font-medium text-slate-700">
                自动检测并自动更新
              </span>
              <button
                type="button"
                role="switch"
                aria-checked={draft.autoUpdate}
                aria-label="自动检测并自动更新"
                onClick={() =>
                  setDraft((p) => ({ ...p, autoUpdate: !p.autoUpdate }))
                }
                className={`relative inline-flex h-4 w-7 shrink-0 cursor-pointer rounded-full border-2 border-transparent transition-colors ${
                  draft.autoUpdate ? 'bg-sky-600' : 'bg-slate-300'
                }`}
              >
                <span
                  className={`pointer-events-none inline-block h-3 w-3 transform rounded-full bg-white shadow-sm transition-transform ${
                    draft.autoUpdate ? 'translate-x-3' : 'translate-x-0'
                  }`}
                />
              </button>
            </div>

            <div className="space-y-1 rounded-md border border-slate-200/80 bg-white px-2.5 py-1.5 text-[11px]">
              <div className={`font-medium ${updateSummary.toneClass}`}>
                {updateSummary.label}
              </div>
              {updateStatus.message &&
                updateStatus.message !== updateSummary.label && (
                  <div className="text-slate-600">{updateStatus.message}</div>
                )}
              {updateStatus.state === 'downloading' &&
                updateStatus.totalBytes > 0 && (
                  <div className="space-y-1 pt-0.5 tabular-nums">
                    <div className="h-1.5 w-full overflow-hidden rounded-full bg-slate-200">
                      <div
                        className="h-full rounded-full bg-sky-600 transition-all duration-200"
                        style={{ width: `${downloadPct}%` }}
                      />
                    </div>
                    <div className="text-right text-[10.5px] text-slate-500">
                      {formatTransferBytes(updateStatus.downloadedBytes)} /{' '}
                      {formatTransferBytes(updateStatus.totalBytes)} (
                      {downloadPct.toFixed(0)}%)
                    </div>
                  </div>
                )}
            </div>

            {updateError && (
              <div className="rounded-md border border-rose-200 bg-rose-50 px-2.5 py-1.5 text-[11px] text-rose-700">
                {updateError}
              </div>
            )}

            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-1.5">
                <button
                  type="button"
                  disabled={isUpdateBusy}
                  onClick={() => void handleCheckUpdate()}
                  className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-2.5 py-1 text-[11px] font-medium text-slate-700 hover:bg-slate-100 disabled:opacity-50"
                >
                  {checkingUpdate || updateStatus.state === 'checking' ? (
                    <Loader2 className="h-3 w-3 animate-spin" />
                  ) : (
                    <RefreshCw className="h-3 w-3" />
                  )}
                  <span>立即检查更新</span>
                </button>

                {canApplyUpdate && (
                  <button
                    type="button"
                    disabled={isUpdateBusy}
                    onClick={() => void handleApplyUpdate()}
                    className="inline-flex items-center gap-1 rounded-md bg-sky-600 px-2.5 py-1 text-[11px] font-medium text-white shadow-sm hover:bg-sky-700 disabled:opacity-50"
                  >
                    {applyingUpdate ? (
                      <Loader2 className="h-3 w-3 animate-spin" />
                    ) : (
                      <ArrowUpCircle className="h-3 w-3" />
                    )}
                    <span>立即更新</span>
                  </button>
                )}
              </div>

              {safeReleaseUrl && (
                <button
                  type="button"
                  onClick={() => bridge.openExternalUrl(safeReleaseUrl)}
                  className="inline-flex items-center gap-1 text-[11px] font-medium text-sky-600 hover:text-sky-800 hover:underline"
                >
                  <span>查看 Release</span>
                  <ExternalLink className="h-3 w-3" />
                </button>
              )}
            </div>
          </div>

          {/* Test feedback */}
          {testResult && (
            <div className="rounded-md border border-emerald-200 bg-emerald-50 px-2.5 py-2 text-[11px] text-emerald-800 tabular-nums">
              <div className="flex items-center gap-1 font-semibold">
                <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
                <span>连接正常！当前免费额度占用：</span>
              </div>
              <div className="mt-1 text-emerald-700">
                存储 {formatDecimalGB(testResult.usedStorageBytes)} / 9.50 GB · A
                类 {formatOpsWan(testResult.usedClassAOps)} / 95 万 · B 类{' '}
                {formatOpsWan(testResult.usedClassBOps)} / 950 万
              </div>
              {testResult.notice && testResult.notice.trim() !== '' && (
                <div className="mt-1.5 flex items-start gap-1.5 rounded border border-amber-200 bg-amber-50 px-2 py-1 text-[11px] leading-snug text-amber-800">
                  <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0 text-amber-600" />
                  <span>{testResult.notice}</span>
                </div>
              )}
            </div>
          )}

          {errorMsg && (
            <div className="rounded-md border border-rose-200 bg-rose-50 px-2.5 py-2 text-[11px] text-rose-700">
              {errorMsg}
            </div>
          )}
        </div>

        {/* Footer */}
        <div className="flex shrink-0 items-center justify-between border-t border-slate-200 bg-slate-50 px-4 py-2.5 text-xs">
          <button
            type="button"
            onClick={handleTest}
            disabled={testing || saving}
            className="inline-flex items-center gap-1.5 rounded-md border border-slate-300 bg-white px-2.5 py-1.5 font-medium text-slate-700 hover:bg-slate-100 disabled:opacity-50"
          >
            {testing && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
            <span>测试连接并查额度</span>
          </button>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={onClose}
              className="rounded-md px-2.5 py-1.5 font-medium text-slate-600 hover:bg-slate-200/70"
            >
              取消
            </button>
            <button
              type="submit"
              disabled={saving}
              className="rounded-md bg-sky-600 px-3 py-1.5 font-medium text-white shadow-sm hover:bg-sky-700 disabled:opacity-50"
            >
              {saving ? '保存中...' : '保存设置'}
            </button>
          </div>
        </div>
      </form>
    </div>
  );
}
