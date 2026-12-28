import {
  ArrowDownToLine,
  ArrowUpFromLine,
  FolderOpen,
  RefreshCw,
  Settings,
} from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import {
  bridge,
  DEFAULT_CONFIG,
  DEFAULT_PROGRESS,
  DEFAULT_QUOTA,
} from './bridge';
import { FileQueueList } from './components/FileQueueList';
import { QuotaMeters } from './components/QuotaMeters';
import { RiskAlertModal } from './components/RiskAlertModal';
import { SettingsModal } from './components/SettingsModal';
import { TaskProgressCard } from './components/TaskProgressCard';
import type {
  Config,
  DownloadRecord,
  LocalFileItem,
  LocalFileStatus,
  ObjectMeta,
  QuotaSnapshot,
  RiskBlockedEvent,
  Role,
  TaskProgress,
} from './types';

function isConfigReady(cfg: Config): boolean {
  return Boolean(
    cfg.syncDir.trim() &&
      cfg.accountId.trim() &&
      cfg.accessKeyId.trim() &&
      cfg.secretAccessKey.trim() &&
      cfg.bucketName.trim(),
  );
}

function shortenPath(p: string): string {
  const clean = p.trim();
  if (!clean) return '点击配置本地同步目录';
  const parts = clean.split(/[\\/]/).filter(Boolean);
  if (parts.length <= 2) return clean;
  return `…/${parts.slice(-2).join('/')}`;
}

export default function App() {
  const [config, setConfig] = useState<Config>(DEFAULT_CONFIG);
  const [quota, setQuota] = useState<QuotaSnapshot>(DEFAULT_QUOTA);
  const [progress, setProgress] = useState<TaskProgress>(DEFAULT_PROGRESS);
  const [localFiles, setLocalFiles] = useState<LocalFileItem[]>([]);
  const [checkedPaths, setCheckedPaths] = useState<Set<string>>(new Set());
  const [remotePending, setRemotePending] = useState<ObjectMeta[]>([]);
  const [downloadHistory, setDownloadHistory] = useState<DownloadRecord[]>([]);

  const [settingsOpen, setSettingsOpen] = useState(false);
  const [riskEvent, setRiskEvent] = useState<RiskBlockedEvent | null>(null);
  const [refreshingQuota, setRefreshingQuota] = useState(false);
  const [scanning, setScanning] = useState(false);
  const [bannerError, setBannerError] = useState('');

  const mountedRef = useRef(true);
  const loadSeqRef = useRef(0);
  const knownStatusRef = useRef<Map<string, LocalFileStatus>>(new Map());
  const roleRef = useRef<Role>(DEFAULT_CONFIG.role);
  const syncDirRef = useRef<string>(DEFAULT_CONFIG.syncDir.trim());

  const applyConfig = useCallback((nextCfg: Config) => {
    const prevRole = roleRef.current;
    const prevDir = syncDirRef.current;
    const nextDir = nextCfg.syncDir.trim();

    roleRef.current = nextCfg.role;
    syncDirRef.current = nextDir;

    if (prevRole !== nextCfg.role || prevDir !== nextDir) {
      knownStatusRef.current = new Map();
      setCheckedPaths(new Set());
    }
    setConfig(nextCfg);
  }, []);

  const reconcileFilesAndSelection = useCallback(
    (items: LocalFileItem[], resetAll = false) => {
      const prevKnown = resetAll
        ? new Map<string, LocalFileStatus>()
        : new Map(knownStatusRef.current);
      const nextKnown = new Map<string, LocalFileStatus>();
      for (const item of items) {
        nextKnown.set(item.relPath, item.status);
      }
      knownStatusRef.current = nextKnown;

      setLocalFiles(items);
      setCheckedPaths((prev) => {
        const next = resetAll ? new Set<string>() : new Set(prev);

        for (const item of items) {
          const oldStatus = prevKnown.get(item.relPath);

          if (item.status === 'writing' || item.status === 'waiting_remote') {
            next.delete(item.relPath);
          } else if (oldStatus === undefined || oldStatus !== item.status) {
            if (item.defaultChecked) {
              next.add(item.relPath);
            } else {
              next.delete(item.relPath);
            }
          }
        }

        // Prune deleted files
        for (const existing of Array.from(next)) {
          if (!nextKnown.has(existing)) {
            next.delete(existing);
          }
        }

        return next;
      });
    },
    [],
  );

  const loadFilesForRole = useCallback(
    async (targetRole: Role, resetSelection = false) => {
      const reqId = ++loadSeqRef.current;
      setScanning(true);
      try {
        if (targetRole === 'uploader') {
          const files = await bridge.getLocalFiles();
          if (
            !mountedRef.current ||
            reqId !== loadSeqRef.current ||
            roleRef.current !== targetRole
          ) {
            return;
          }
          reconcileFilesAndSelection(files, resetSelection);
        } else {
          const view = await bridge.getRemoteAndHistory();
          if (
            !mountedRef.current ||
            reqId !== loadSeqRef.current ||
            roleRef.current !== targetRole
          ) {
            return;
          }
          setRemotePending(view.pending ?? []);
          setDownloadHistory(view.history ?? []);
          if (view.quota?.checkedAt) {
            setQuota(view.quota);
          }
        }
      } catch (err) {
        if (
          mountedRef.current &&
          reqId === loadSeqRef.current &&
          roleRef.current === targetRole
        ) {
          setBannerError(err instanceof Error ? err.message : String(err));
        }
      } finally {
        if (mountedRef.current && reqId === loadSeqRef.current) {
          setScanning(false);
        }
      }
    },
    [reconcileFilesAndSelection],
  );

  // Initial bootstrap + Wails runtime event subscriptions
  useEffect(() => {
    mountedRef.current = true;

    async function bootstrap() {
      try {
        const [cfg, prog] = await Promise.all([
          bridge.getConfig(),
          bridge.getTaskProgress(),
        ]);
        if (!mountedRef.current) return;
        applyConfig(cfg);
        setProgress(prog);

        await loadFilesForRole(cfg.role, true);

        if (
          mountedRef.current &&
          roleRef.current === 'uploader' &&
          cfg.role === 'uploader' &&
          isConfigReady(cfg)
        ) {
          try {
            const snap = await bridge.refreshQuota();
            if (mountedRef.current) setQuota(snap);
          } catch {
            // Quota notice/error handled silently on initial boot
          }
        }
      } catch (err) {
        if (mountedRef.current) {
          setBannerError(err instanceof Error ? err.message : String(err));
        }
      }
    }

    void bootstrap();

    const offProgress = bridge.onEvent<TaskProgress>('task:progress', (p) => {
      if (mountedRef.current && p) setProgress(p);
    });
    const offQuota = bridge.onEvent<QuotaSnapshot>('quota:updated', (snap) => {
      if (mountedRef.current && snap) setQuota(snap);
    });
    const offConfig = bridge.onEvent<Config>('config:updated', (cfg) => {
      if (mountedRef.current && cfg) applyConfig(cfg);
    });
    const offFiles = bridge.onEvent('files:changed', () => {
      if (mountedRef.current) {
        void loadFilesForRole(roleRef.current, false);
      }
    });
    const offRisk = bridge.onEvent<RiskBlockedEvent>(
      'risk:blocked',
      (payload) => {
        if (!mountedRef.current || !payload) return;
        setRiskEvent(payload);
        if (payload.snapshot?.checkedAt) {
          setQuota(payload.snapshot);
        }
        if (payload.config) {
          applyConfig(payload.config);
        } else {
          setConfig((prev) => ({
            ...prev,
            autoUpload: false,
            autoDownload: false,
          }));
          void bridge.getConfig().then((latest) => {
            if (mountedRef.current) applyConfig(latest);
          });
        }
      },
    );

    return () => {
      mountedRef.current = false;
      offProgress();
      offQuota();
      offConfig();
      offFiles();
      offRisk();
    };
  }, [applyConfig, loadFilesForRole]);

  const configured = isConfigReady(config);

  async function handleRoleSwitch(nextRole: Role) {
    if (nextRole === config.role || progress.active) return;
    setBannerError('');
    const seqBeforeSave = loadSeqRef.current;
    try {
      const nextCfg: Config = { ...config, role: nextRole };
      await bridge.saveConfig(nextCfg);
      const saved = await bridge.getConfig();
      applyConfig(saved);
      if (loadSeqRef.current === seqBeforeSave) {
        await loadFilesForRole(saved.role, true);
      }
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleAutomationUpdate(
    autoUpload: boolean,
    autoDownload: boolean,
    pollIntervalSec: number,
  ) {
    setBannerError('');
    try {
      const updated = await bridge.setAutomation(
        autoUpload,
        autoDownload,
        pollIntervalSec,
      );
      applyConfig(updated);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleRefreshQuota() {
    setRefreshingQuota(true);
    setBannerError('');
    try {
      const snap = await bridge.refreshQuota();
      setQuota(snap);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    } finally {
      setRefreshingQuota(false);
    }
  }

  function handleTogglePath(relPath: string) {
    setCheckedPaths((prev) => {
      const next = new Set(prev);
      if (next.has(relPath)) {
        next.delete(relPath);
      } else {
        next.add(relPath);
      }
      return next;
    });
  }

  function handleSelectBatch(relPaths: string[], checked: boolean) {
    setCheckedPaths((prev) => {
      const next = new Set(prev);
      for (const p of relPaths) {
        if (checked) {
          next.add(p);
        } else {
          next.delete(p);
        }
      }
      return next;
    });
  }

  // Ordered checked paths preserving localFiles scan order
  const selectedUploadPaths = localFiles
    .filter(
      (f) =>
        checkedPaths.has(f.relPath) &&
        f.status !== 'writing' &&
        f.status !== 'waiting_remote',
    )
    .map((f) => f.relPath);

  async function handleStartUpload() {
    if (selectedUploadPaths.length === 0) return;
    if (!configured) {
      setSettingsOpen(true);
      return;
    }
    setBannerError('');
    try {
      await bridge.startUpload(selectedUploadPaths);
      setCheckedPaths((prev) => {
        const next = new Set(prev);
        for (const p of selectedUploadPaths) {
          next.delete(p);
        }
        return next;
      });
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleStartDownload() {
    if (!configured) {
      setSettingsOpen(true);
      return;
    }
    setBannerError('');
    try {
      await bridge.startDownload();
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    }
  }

  async function handleSaveSettings(nextCfg: Config) {
    const dirOrRoleChanged =
      nextCfg.syncDir.trim() !== config.syncDir.trim() ||
      nextCfg.role !== config.role;
    const seqBeforeSave = loadSeqRef.current;
    await bridge.saveConfig(nextCfg);
    const saved = await bridge.getConfig();
    applyConfig(saved);
    if (loadSeqRef.current === seqBeforeSave) {
      await loadFilesForRole(saved.role, dirOrRoleChanged);
    }
    if (isConfigReady(saved)) {
      try {
        const snap = await bridge.refreshQuota();
        if (mountedRef.current) setQuota(snap);
      } catch {
        // Leave quota notice to refresh button / error display
      }
    }
  }

  async function handleOpenSyncDir() {
    if (!config.syncDir.trim()) {
      setSettingsOpen(true);
      return;
    }
    try {
      await bridge.openSyncDirectory();
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : String(err));
    }
  }

  return (
    <div className="flex h-screen w-full min-w-[440px] flex-col overflow-hidden bg-slate-50 text-slate-900">
      {/* Top Role & Automation Header */}
      <header className="shrink-0 border-b border-slate-200 bg-white px-3.5 pt-2.5 pb-2">
        <div className="flex items-center justify-between gap-2">
          {/* Role Segmented Toggle */}
          <div className="inline-flex rounded-lg bg-slate-100 p-0.5 ring-1 ring-inset ring-slate-200/70">
            <button
              type="button"
              disabled={progress.active}
              onClick={() => void handleRoleSwitch('uploader')}
              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 text-xs font-semibold transition-all ${
                config.role === 'uploader'
                  ? 'bg-white text-sky-700 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900 disabled:opacity-50'
              }`}
            >
              <ArrowUpFromLine className="h-3.5 w-3.5" />
              <span>上传端</span>
            </button>
            <button
              type="button"
              disabled={progress.active}
              onClick={() => void handleRoleSwitch('downloader')}
              className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 text-xs font-semibold transition-all ${
                config.role === 'downloader'
                  ? 'bg-white text-sky-700 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900 disabled:opacity-50'
              }`}
            >
              <ArrowDownToLine className="h-3.5 w-3.5" />
              <span>下载端</span>
            </button>
          </div>

          <button
            type="button"
            onClick={() => setSettingsOpen(true)}
            aria-label="打开设置"
            title="Cloudflare R2 连接与同步目录设置"
            className="relative inline-flex items-center gap-1 rounded-md border border-slate-200 bg-slate-50 px-2 py-1 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-100"
          >
            <Settings className="h-3.5 w-3.5 text-slate-600" />
            <span>设置</span>
            {!configured && (
              <span className="h-2 w-2 rounded-full bg-amber-500" />
            )}
          </button>
        </div>

        {/* Quick Automation Controls */}
        <div className="mt-2 flex items-center justify-between gap-2 text-xs">
          {config.role === 'uploader' ? (
            <div className="flex w-full items-center justify-between">
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  role="switch"
                  aria-checked={config.autoUpload}
                  aria-label="新文件自动上传"
                  onClick={() =>
                    void handleAutomationUpdate(
                      !config.autoUpload,
                      config.autoDownload,
                      config.pollIntervalSec,
                    )
                  }
                  className={`relative inline-flex h-4 w-7 shrink-0 cursor-pointer rounded-full border-2 border-transparent transition-colors ${
                    config.autoUpload ? 'bg-sky-600' : 'bg-slate-300'
                  }`}
                >
                  <span
                    className={`pointer-events-none inline-block h-3 w-3 transform rounded-full bg-white shadow-xs transition-transform ${
                      config.autoUpload ? 'translate-x-3' : 'translate-x-0'
                    }`}
                  />
                </button>
                <span className="font-medium text-slate-700">
                  新文件自动上传
                </span>
              </div>
              <span className="text-[11px] text-slate-400">
                已同步文件绝不主动二次上传
              </span>
            </div>
          ) : (
            <div className="flex w-full items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  role="switch"
                  aria-checked={config.autoDownload}
                  aria-label="自动轮询接收"
                  onClick={() =>
                    void handleAutomationUpdate(
                      config.autoUpload,
                      !config.autoDownload,
                      config.pollIntervalSec,
                    )
                  }
                  className={`relative inline-flex h-4 w-7 shrink-0 cursor-pointer rounded-full border-2 border-transparent transition-colors ${
                    config.autoDownload ? 'bg-sky-600' : 'bg-slate-300'
                  }`}
                >
                  <span
                    className={`pointer-events-none inline-block h-3 w-3 transform rounded-full bg-white shadow-xs transition-transform ${
                      config.autoDownload ? 'translate-x-3' : 'translate-x-0'
                    }`}
                  />
                </button>
                <span className="font-medium text-slate-700">
                  自动轮询接收
                </span>
              </div>

              <div className="flex items-center gap-1">
                <span className="text-[11px] text-slate-500">间隔</span>
                <select
                  aria-label="轮询间隔"
                  value={config.pollIntervalSec}
                  onChange={(e) =>
                    void handleAutomationUpdate(
                      config.autoUpload,
                      config.autoDownload,
                      Number(e.target.value),
                    )
                  }
                  className="rounded border border-slate-200 bg-slate-50 px-1.5 py-0.5 text-[11px] font-medium text-slate-700 focus:border-sky-500 focus:outline-none"
                >
                  <option value={30}>30秒</option>
                  <option value={60}>60秒</option>
                  <option value={300}>5分钟</option>
                </select>
              </div>
            </div>
          )}
        </div>
      </header>

      {/* 3-Bar Free-Tier Quota Meters */}
      <QuotaMeters
        quota={quota}
        refreshing={refreshingQuota}
        configured={configured}
        onRefresh={() => void handleRefreshQuota()}
      />

      {/* Transient Error Banner */}
      {bannerError && (
        <div className="mx-3.5 mt-2 flex shrink-0 items-center justify-between rounded-md border border-rose-200 bg-rose-50 px-2.5 py-1.5 text-[11px] text-rose-700">
          <span className="truncate pr-2">{bannerError}</span>
          <button
            type="button"
            onClick={() => setBannerError('')}
            className="shrink-0 font-medium text-rose-600 hover:underline"
          >
            关闭
          </button>
        </div>
      )}

      {/* Active Relay Stepper Card */}
      <TaskProgressCard
        role={config.role}
        progress={progress}
        onCancel={() => void bridge.cancelTask()}
      />

      {/* Main Scrollable File / History Queue */}
      <FileQueueList
        role={config.role}
        localFiles={localFiles}
        checkedPaths={checkedPaths}
        onTogglePath={handleTogglePath}
        onSelectBatch={handleSelectBatch}
        remotePending={remotePending}
        downloadHistory={downloadHistory}
        activeFile={progress.active ? progress.currentFile : ''}
      />

      {/* Bottom Action Bar */}
      <footer className="flex shrink-0 items-center justify-between gap-2 border-t border-slate-200 bg-white px-3.5 py-2.5">
        <button
          type="button"
          onClick={() => void handleOpenSyncDir()}
          title={config.syncDir || '点击打开目录设置'}
          className="inline-flex min-w-0 flex-1 items-center gap-1.5 rounded-md px-1.5 py-1 text-left text-xs text-slate-600 transition-colors hover:bg-slate-100 hover:text-slate-900"
        >
          <FolderOpen className="h-3.5 w-3.5 shrink-0 text-sky-600" />
          <span className="truncate font-mono text-[11px]">
            {shortenPath(config.syncDir)}
          </span>
        </button>

        <div className="flex shrink-0 items-center gap-1.5">
          <button
            type="button"
            disabled={scanning}
            onClick={() => void loadFilesForRole(config.role, false)}
            aria-label="刷新扫描"
            className="inline-flex items-center gap-1 rounded-md border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-100 disabled:opacity-50"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${scanning ? 'animate-spin' : ''}`}
            />
            <span>刷新扫描</span>
          </button>

          {config.role === 'uploader' ? (
            <button
              type="button"
              data-testid="primary-upload-btn"
              disabled={selectedUploadPaths.length === 0 || progress.active}
              onClick={() => void handleStartUpload()}
              className="inline-flex items-center justify-center rounded-md bg-sky-600 px-3 py-1.5 text-xs font-semibold text-white shadow-xs transition-colors hover:bg-sky-700 disabled:cursor-not-allowed disabled:bg-slate-300 disabled:text-slate-500 tabular-nums"
            >
              开始上传 ({selectedUploadPaths.length})
            </button>
          ) : (
            <button
              type="button"
              data-testid="primary-download-btn"
              disabled={progress.active}
              onClick={() => void handleStartDownload()}
              className="inline-flex items-center justify-center rounded-md bg-sky-600 px-3 py-1.5 text-xs font-semibold text-white shadow-xs transition-colors hover:bg-sky-700 disabled:cursor-not-allowed disabled:bg-slate-300 disabled:text-slate-500"
            >
              立即检查并拉取
            </button>
          )}
        </div>
      </footer>

      {/* Modals */}
      <SettingsModal
        open={settingsOpen}
        initialConfig={config}
        onClose={() => setSettingsOpen(false)}
        onSelectDirectory={() => bridge.selectDirectory()}
        onTestConnection={(cfg) => bridge.testConnection(cfg)}
        onSave={handleSaveSettings}
      />

      <RiskAlertModal risk={riskEvent} onClose={() => setRiskEvent(null)} />
    </div>
  );
}
