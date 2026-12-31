import '@testing-library/jest-dom/vitest';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { StrictMode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import App from '../App';
import {
  bridge,
  DEFAULT_APP_VERSION,
  DEFAULT_CONFIG,
  DEFAULT_PROGRESS,
  DEFAULT_QUOTA,
  DEFAULT_UPDATE_STATUS,
} from '../bridge';
import type {
  AppEventName,
  Config,
  LocalFileItem,
  QuotaSnapshot,
  RiskBlockedEvent,
  TaskProgress,
  UpdateStatus,
} from '../types';

type ListenerMap = Map<AppEventName, Set<(payload: unknown) => void>>;

function setupBridgeMock(overrides?: {
  config?: Partial<Config>;
  quota?: Partial<QuotaSnapshot>;
  files?: LocalFileItem[];
  progress?: Partial<TaskProgress>;
  version?: string;
  updateStatus?: Partial<UpdateStatus>;
}) {
  const listeners: ListenerMap = new Map();

  let currentConfig: Config = {
    ...DEFAULT_CONFIG,
    role: 'uploader',
    syncDir: '/Users/demo/SyncBox',
    accountId: 'cf-acct-01',
    accessKeyId: 'r2-ak-01',
    secretAccessKey: 'r2-sk-01',
    bucketName: 'cross-border-relay',
    prefix: 'sync-relay/',
    cfApiToken: 'cf-token',
    autoUpload: false,
    autoDownload: false,
    pollIntervalSec: 60,
    uploadConcurrency: 8,
    partSizeMb: 0,
    autoUpdate: true,
    githubRepo: 'ElvisJENSEN/r2sync',
    ...overrides?.config,
  };

  const currentQuota: QuotaSnapshot = {
    ...DEFAULT_QUOTA,
    checkedAt: 1700000000,
    ...overrides?.quota,
  };

  const currentFiles: LocalFileItem[] = overrides?.files ?? [];

  const currentProgress: TaskProgress = {
    ...DEFAULT_PROGRESS,
    role: currentConfig.role,
    ...overrides?.progress,
  };

  const currentVersion = overrides?.version ?? DEFAULT_APP_VERSION;
  let currentUpdateStatus: UpdateStatus = {
    ...DEFAULT_UPDATE_STATUS,
    currentVersion,
    ...overrides?.updateStatus,
  };

  vi.spyOn(bridge, 'getConfig').mockImplementation(async () => ({ ...currentConfig }));
  vi.spyOn(bridge, 'saveConfig').mockImplementation(async (cfg: Config) => {
    currentConfig = { ...cfg };
  });
  vi.spyOn(bridge, 'setAutomation').mockImplementation(
    async (autoUpload, autoDownload, pollIntervalSec) => {
      currentConfig = {
        ...currentConfig,
        autoUpload,
        autoDownload,
        pollIntervalSec,
      };
      return { ...currentConfig };
    },
  );
  vi.spyOn(bridge, 'refreshQuota').mockImplementation(async () => ({ ...currentQuota }));
  vi.spyOn(bridge, 'getLocalFiles').mockImplementation(async () => [...currentFiles]);
  vi.spyOn(bridge, 'getRemoteAndHistory').mockImplementation(async () => ({
    pending: [],
    history: [],
    quota: { ...currentQuota },
  }));
  vi.spyOn(bridge, 'getTaskProgress').mockImplementation(async () => ({
    ...currentProgress,
  }));
  vi.spyOn(bridge, 'getVersion').mockImplementation(async () => currentVersion);
  vi.spyOn(bridge, 'getUpdateStatus').mockImplementation(async () => ({
    ...currentUpdateStatus,
  }));
  const checkForUpdateSpy = vi
    .spyOn(bridge, 'checkForUpdate')
    .mockImplementation(async () => ({ ...currentUpdateStatus }));
  const applyUpdateSpy = vi
    .spyOn(bridge, 'applyUpdate')
    .mockImplementation(async () => ({ ...currentUpdateStatus }));
  const startUploadSpy = vi
    .spyOn(bridge, 'startUpload')
    .mockImplementation(async () => {});
  const startDownloadSpy = vi
    .spyOn(bridge, 'startDownload')
    .mockImplementation(async () => {});
  const cancelTaskSpy = vi
    .spyOn(bridge, 'cancelTask')
    .mockImplementation(async () => {});

  vi.spyOn(bridge, 'onEvent').mockImplementation(
    <T = unknown>(eventName: AppEventName, handler: (payload: T) => void) => {
      let set = listeners.get(eventName);
      if (!set) {
        set = new Set();
        listeners.set(eventName, set);
      }
      const wrapped = handler as unknown as (payload: unknown) => void;
      set.add(wrapped);
      return () => {
        set?.delete(wrapped);
      };
    },
  );

  function emit<T>(eventName: AppEventName, payload: T) {
    const set = listeners.get(eventName);
    if (!set) return;
    for (const fn of set) {
      fn(payload);
    }
  }

  return {
    emit,
    startUploadSpy,
    startDownloadSpy,
    cancelTaskSpy,
    checkForUpdateSpy,
    applyUpdateSpy,
    setMockConfig(next: Partial<Config>) {
      currentConfig = { ...currentConfig, ...next };
    },
    setMockUpdateStatus(next: Partial<UpdateStatus>) {
      currentUpdateStatus = { ...currentUpdateStatus, ...next };
    },
  };
}

describe('Compact 500x640 R2 Relay Sync Desktop UI', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it('renders decimal x.xx / 9.50 GB quota meters, warning/danger thresholds (>80% / >=95%), and missing Analytics Token notice', async () => {
    const { emit } = setupBridgeMock({
      quota: {
        // 8.20 decimal GB out of 9.50 decimal GB = 86.3% (> 80% warning)
        usedStorageBytes: 8_200_000_000,
        safeStorageBytes: 9_500_000_000,
        // 920,000 out of 950,000 = 96.8% (>= 95% danger)
        usedClassAOps: 920_000,
        safeClassAOps: 950_000,
        // 120,000 out of 9,500,000 = 1.26% (normal)
        usedClassBOps: 120_000,
        safeClassBOps: 9_500_000,
        analyticsVerified: false,
        notice:
          '未配置 Cloudflare Analytics API Token，仅基于当前存储桶与本地/桶内账本保守统计额度',
      },
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText(/8\.20\s*\/\s*9\.50\s*GB/)).toBeInTheDocument();
    });

    const storageBar = screen.getByTestId('quota-bar-storage');
    const classABar = screen.getByTestId('quota-bar-class-a');
    const classBBar = screen.getByTestId('quota-bar-class-b');

    // >80% warning (amber/yellow), >=95% danger (red/rose), <80% safe (emerald/green)
    expect(storageBar.dataset.tone).toBe('warning');
    expect(classABar.dataset.tone).toBe('danger');
    expect(classBBar.dataset.tone).toBe('normal');

    // Analytics Token unverified notice is visible
    expect(
      screen.getByText(/未配置 Cloudflare Analytics API Token/),
    ).toBeInTheDocument();

    // Emitting quota:updated above 95% flips storage bar to danger
    act(() => {
      emit<QuotaSnapshot>('quota:updated', {
        ...DEFAULT_QUOTA,
        usedStorageBytes: 9_400_000_000,
        safeStorageBytes: 9_500_000_000,
        analyticsVerified: true,
        notice: '',
        checkedAt: 1700000050,
      });
    });

    await waitFor(() => {
      expect(screen.getByText(/9\.40\s*\/\s*9\.50\s*GB/)).toBeInTheDocument();
      expect(screen.getByTestId('quota-bar-storage').dataset.tone).toBe('danger');
    });
  });

  it('checks pending files by default, leaves synced files unchecked even with 本地有更新, and enables manual re-sync when checked', async () => {
    const user = userEvent.setup();
    const { startUploadSpy } = setupBridgeMock({
      files: [
        {
          relPath: 'new-archive.tar.gz',
          size: 520_000_000,
          mtime: 1700000100,
          status: 'pending',
          localModified: false,
          defaultChecked: true,
        },
        {
          relPath: 'docs/already-sent.pdf',
          size: 12_500_000,
          mtime: 1700000200,
          status: 'synced',
          localModified: true,
          defaultChecked: false,
        },
      ],
    });

    render(<App />);

    // Default tab or "全部" tab shows files; verify pending file is checked by default
    await waitFor(() => {
      expect(screen.getByText('new-archive.tar.gz')).toBeInTheDocument();
    });

    // Switch to "全部" tab to inspect both pending and synced items side-by-side
    await user.click(screen.getByRole('tab', { name: /全部/ }));

    const pendingRow = screen.getByTestId('file-row-new-archive.tar.gz');
    const syncedRow = screen.getByTestId('file-row-docs/already-sent.pdf');

    const pendingCheckbox = within(pendingRow).getByRole('checkbox');
    const syncedCheckbox = within(syncedRow).getByRole('checkbox');

    expect(pendingCheckbox).toBeChecked();
    expect(syncedCheckbox).not.toBeChecked();
    expect(within(syncedRow).getByText('本地有更新')).toBeInTheDocument();

    // Uncheck the pending file -> upload button disables with count 0
    await user.click(pendingCheckbox);
    expect(pendingCheckbox).not.toBeChecked();

    const uploadBtn = screen.getByTestId('primary-upload-btn');
    expect(uploadBtn).toBeDisabled();

    // Manually check the synced file -> enables manual re-sync "开始上传 (1)"
    await user.click(syncedCheckbox);
    expect(syncedCheckbox).toBeChecked();
    expect(uploadBtn).not.toBeDisabled();
    expect(uploadBtn).toHaveTextContent(/开始上传.*\(1\)/);

    await user.click(uploadBtn);
    expect(startUploadSpy).toHaveBeenCalledWith(['docs/already-sent.pdf']);
  });

  it('displays the 4-stage relay stepper, transfer speed in MB/s, and queue remainder on active upload task', async () => {
    setupBridgeMock({
      progress: {
        active: true,
        role: 'uploader',
        phase: 'uploading',
        currentFile: 'footage/clip-4k.mov',
        bytesDone: 1_500_000_000,
        bytesTotal: 3_000_000_000,
        speedBps: 25 * 1024 * 1024, // ~25.0 MB/s (or decimal MB/s)
        queueCompleted: 1,
        queueTotal: 4,
        queueRemaining: 2,
        message: '正在并发分片上传至 Cloudflare R2...',
        lastError: '',
      },
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText('footage/clip-4k.mov')).toBeInTheDocument();
    });

    const card = screen.getByTestId('task-progress-card');
    expect(within(card).getByText(/校验准备/)).toBeInTheDocument();
    expect(within(card).getByText(/分片上传中/)).toBeInTheDocument();
    expect(within(card).getByText(/等待异地接收清理/)).toBeInTheDocument();
    expect(within(card).getByText(/完成/)).toBeInTheDocument();
    expect(within(card).getByText(/MB\/s/)).toBeInTheDocument();
    expect(within(card).getByText(/剩余\s*2/)).toBeInTheDocument();
  });

  it('pops RiskAlertModal with exact rejection reasons and reflects auto-disabled automation toggle upon risk:blocked', async () => {
    const { emit, setMockConfig } = setupBridgeMock({
      config: {
        role: 'uploader',
        autoUpload: true,
      },
    });

    render(<App />);

    const autoSwitch = await screen.findByRole('switch', {
      name: /新文件自动上传/,
    });
    expect(autoSwitch).toHaveAttribute('aria-checked', 'true');

    setMockConfig({ autoUpload: false });

    const riskPayload: RiskBlockedEvent = {
      reasons: [
        '存储容量预估将达 9.85 GB，超出 9.50 GB (95%) 安全红线',
        '本月 A 类操作请求预估将达 951,200 次，超出 950,000 次安全红线',
      ],
      snapshot: {
        ...DEFAULT_QUOTA,
        usedStorageBytes: 9_100_000_000,
        usedClassAOps: 949_900,
        checkedAt: 1700000900,
      },
      estStorageDelta: 750_000_000,
      estClassADelta: 1_300,
      estClassBDelta: 72,
    };

    act(() => {
      emit('risk:blocked', riskPayload);
    });

    const modal = await screen.findByRole('alertdialog');
    expect(
      within(modal).getByText(
        '存储容量预估将达 9.85 GB，超出 9.50 GB (95%) 安全红线',
      ),
    ).toBeInTheDocument();
    expect(
      within(modal).getByText(
        '本月 A 类操作请求预估将达 951,200 次，超出 950,000 次安全红线',
      ),
    ).toBeInTheDocument();

    // Automation toggle reflects auto-disabled state
    await waitFor(() => {
      expect(
        screen.getByRole('switch', { name: /新文件自动上传/ }),
      ).toHaveAttribute('aria-checked', 'false');
    });
  });

  it('supports downloader role poll controls (30s/60s/5m), pending/history tabs, and SettingsModal connection test', async () => {
    const user = userEvent.setup();
    const { startDownloadSpy } = setupBridgeMock({
      config: {
        role: 'downloader',
        autoDownload: true,
        pollIntervalSec: 60,
      },
    });

    vi.spyOn(bridge, 'getRemoteAndHistory').mockResolvedValue({
      pending: [
        {
          key: 'sync-relay/files/backup.zip',
          relPath: 'backup.zip',
          size: 256_000_000,
          sha256: 'abcdef1234567890',
          origMtime: 1700000100,
          lastModified: '2026-12-28T10:00:00Z',
          etag: 'etag-1',
        },
      ],
      history: [
        {
          relPath: 'done-report.pdf',
          size: 4_200_000,
          sha256: '1234567890abcdef',
          completedAt: 1700000200,
        },
      ],
      quota: {
        ...DEFAULT_QUOTA,
        usedStorageBytes: 256_000_000,
        checkedAt: 1700000300,
      },
    });

    const testConnNotice =
      '未配置 Cloudflare Analytics API Token，仅基于当前存储桶与本地/桶内账本保守统计额度';
    const testConnSpy = vi
      .spyOn(bridge, 'testConnection')
      .mockResolvedValue({
        ...DEFAULT_QUOTA,
        usedStorageBytes: 256_000_000,
        analyticsVerified: false,
        notice: testConnNotice,
        checkedAt: 1700000400,
      });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText('backup.zip')).toBeInTheDocument();
    });

    // Change poll interval from 60s to 5m (300s)
    const intervalSelect = screen.getByRole('combobox', { name: /轮询间隔/ });
    await user.selectOptions(intervalSelect, '300');
    expect(bridge.setAutomation).toHaveBeenCalledWith(false, true, 300);

    // Switch to history tab
    await user.click(screen.getByRole('tab', { name: /已接收清理记录/ }));
    expect(screen.getByText('done-report.pdf')).toBeInTheDocument();

    // Trigger manual download check
    await user.click(screen.getByTestId('primary-download-btn'));
    expect(startDownloadSpy).toHaveBeenCalledTimes(1);

    // Open SettingsModal and test R2 connection
    await user.click(screen.getByRole('button', { name: /打开设置/ }));
    const dialog = screen.getByRole('dialog');
    await user.click(
      within(dialog).getByRole('button', { name: /测试连接并查额度/ }),
    );
    expect(testConnSpy).toHaveBeenCalledTimes(1);
    expect(await within(dialog).findByText(/连接正常/)).toBeInTheDocument();
    expect(within(dialog).getByText(testConnNotice)).toBeInTheDocument();
  });

  it('auto-checks newly added and newly settled pending files on incremental files:changed under React.StrictMode', async () => {
    const user = userEvent.setup();
    let filesSnapshot: LocalFileItem[] = [
      {
        relPath: 'already-synced.zip',
        size: 10_000_000,
        mtime: 1700000100,
        status: 'synced',
        localModified: false,
        defaultChecked: false,
      },
      {
        relPath: 'settling-video.mp4',
        size: 100_000_000,
        mtime: 1700000150,
        status: 'writing',
        localModified: false,
        defaultChecked: false,
      },
    ];

    const { emit } = setupBridgeMock({
      files: filesSnapshot,
    });
    vi.spyOn(bridge, 'getLocalFiles').mockImplementation(async () => [
      ...filesSnapshot,
    ]);

    render(
      <StrictMode>
        <App />
      </StrictMode>,
    );

    await waitFor(() => {
      expect(screen.getByText('settling-video.mp4')).toBeInTheDocument();
    });

    // Switch to "全部" tab so synced, settled, and brand-new files are all visible
    await user.click(screen.getByRole('tab', { name: /全部/ }));

    expect(
      within(screen.getByTestId('file-row-already-synced.zip')).getByRole(
        'checkbox',
      ),
    ).not.toBeChecked();
    expect(
      within(screen.getByTestId('file-row-settling-video.mp4')).getByRole(
        'checkbox',
      ),
    ).not.toBeChecked();

    // Incremental scan: settling-video.mp4 finishes writing -> pending, and brand-new.tar appears as pending
    filesSnapshot = [
      ...filesSnapshot.filter((f) => f.relPath === 'already-synced.zip'),
      {
        relPath: 'settling-video.mp4',
        size: 150_000_000,
        mtime: 1700000160,
        status: 'pending',
        localModified: false,
        defaultChecked: true,
      },
      {
        relPath: 'brand-new.tar',
        size: 80_000_000,
        mtime: 1700000170,
        status: 'pending',
        localModified: false,
        defaultChecked: true,
      },
    ];

    act(() => {
      emit('files:changed', Date.now());
    });

    await waitFor(() => {
      expect(screen.getByText('brand-new.tar')).toBeInTheDocument();
    });

    expect(
      within(screen.getByTestId('file-row-settling-video.mp4')).getByRole(
        'checkbox',
      ),
    ).toBeChecked();
    expect(
      within(screen.getByTestId('file-row-brand-new.tar')).getByRole(
        'checkbox',
      ),
    ).toBeChecked();
    expect(
      within(screen.getByTestId('file-row-already-synced.zip')).getByRole(
        'checkbox',
      ),
    ).not.toBeChecked();
    expect(screen.getByTestId('primary-upload-btn')).toHaveTextContent(
      /开始上传.*\(2\)/,
    );
  });

  it('uses updated role immediately when config:updated and files:changed fire synchronously in the same tick', async () => {
    const { emit } = setupBridgeMock({
      config: {
        role: 'downloader',
      },
      files: [
        {
          relPath: 'switched-uploader-file.bin',
          size: 42_000,
          mtime: 1700000500,
          status: 'pending',
          localModified: false,
          defaultChecked: true,
        },
      ],
    });

    const getRemoteSpy = vi.spyOn(bridge, 'getRemoteAndHistory');
    const getLocalSpy = vi.spyOn(bridge, 'getLocalFiles');

    render(<App />);

    // Wait for initial downloader bootstrap to complete
    await waitFor(() => {
      expect(getRemoteSpy).toHaveBeenCalledTimes(1);
    });
    getRemoteSpy.mockClear();
    getLocalSpy.mockClear();

    const switchedCfg: Config = {
      ...DEFAULT_CONFIG,
      role: 'uploader',
      syncDir: '/Users/demo/SyncBox',
      accountId: 'cf-acct-01',
      accessKeyId: 'r2-ak-01',
      secretAccessKey: 'r2-sk-01',
      bucketName: 'cross-border-relay',
      prefix: 'sync-relay/',
    };

    // Simulate SaveConfig emitting config:updated and files:changed back-to-back in the same tick
    act(() => {
      emit('config:updated', switchedCfg);
      emit('files:changed', Date.now());
    });

    await waitFor(() => {
      expect(getLocalSpy).toHaveBeenCalledTimes(1);
      expect(
        screen.getByText('switched-uploader-file.bin'),
      ).toBeInTheDocument();
    });

    expect(getRemoteSpy).not.toHaveBeenCalled();
  });

  it('renders current version badge and updates uploadConcurrency and autoUpdate settings', async () => {
    const user = userEvent.setup();
    setupBridgeMock({
      version: 'v1.1.0',
      config: {
        uploadConcurrency: 8,
        autoUpdate: true,
        githubRepo: 'ElvisJENSEN/r2sync',
      },
    });

    const saveConfigSpy = vi.spyOn(bridge, 'saveConfig');

    render(<App />);

    // Version badge appears in main header
    expect(await screen.findByTestId('app-version-badge')).toHaveTextContent(
      'v1.1.0',
    );

    // Open Settings modal and check version, concurrency control, and auto-update controls
    await user.click(screen.getByRole('button', { name: /打开设置/ }));
    const dialog = screen.getByRole('dialog');

    expect(within(dialog).getByText('v1.1.0')).toBeInTheDocument();
    expect(
      within(dialog).getByLabelText(/GitHub 仓库/),
    ).toHaveValue('ElvisJENSEN/r2sync');

    const concurrencySelect = within(dialog).getByRole('combobox', {
      name: /单文件上传并发线程数/,
    });
    expect(concurrencySelect).toHaveValue('8');
    expect(
      within(concurrencySelect).getByRole('option', {
        name: /8 线程（默认推荐）/,
      }),
    ).toBeInTheDocument();
    expect(
      within(concurrencySelect).getAllByRole('option'),
    ).toHaveLength(16);

    await user.selectOptions(concurrencySelect, '12');

    const autoUpdateSwitch = within(dialog).getByRole('switch', {
      name: /自动检测并自动更新/,
    });
    expect(autoUpdateSwitch).toHaveAttribute('aria-checked', 'true');
    await user.click(autoUpdateSwitch);
    expect(autoUpdateSwitch).toHaveAttribute('aria-checked', 'false');

    await user.click(within(dialog).getByRole('button', { name: /保存设置/ }));

    await waitFor(() => {
      expect(saveConfigSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          uploadConcurrency: 12,
          autoUpdate: false,
          githubRepo: 'ElvisJENSEN/r2sync',
        }),
      );
    });
  });

  it('displays multi-segment badge and upload thread count on TaskProgressCard', async () => {
    const { emit } = setupBridgeMock({
      config: {
        role: 'uploader',
      },
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId('task-progress-card')).toBeInTheDocument();
    });

    act(() => {
      emit<TaskProgress>('task:progress', {
        active: true,
        role: 'uploader',
        phase: 'uploading',
        currentFile: 'raw/master-cut.mov',
        bytesDone: 10_000_000_000,
        bytesTotal: 20_000_000_000,
        speedBps: 42 * 1024 * 1024,
        queueCompleted: 0,
        queueTotal: 2,
        queueRemaining: 1,
        segmentIndex: 2,
        segmentTotal: 3,
        uploadThreads: 12,
        message: '正在分段并发上传至 Cloudflare R2...',
        lastError: '',
      });
    });

    const card = screen.getByTestId('task-progress-card');
    await waitFor(() => {
      expect(within(card).getByText('raw/master-cut.mov')).toBeInTheDocument();
    });
    expect(within(card).getByText('分段 2/3')).toBeInTheDocument();
    expect(within(card).getByText('12 线程')).toBeInTheDocument();
    expect(within(card).getByText(/50%/)).toBeInTheDocument();
  });

  it('displays segmented pending badge on downloader FileQueueList', async () => {
    setupBridgeMock({
      config: {
        role: 'downloader',
      },
    });

    vi.spyOn(bridge, 'getRemoteAndHistory').mockResolvedValue({
      pending: [
        {
          key: 'sync-relay/files/huge.iso.r2seg.000002_of_000003',
          relPath: 'huge.iso',
          size: 8_000_000_000,
          sha256: 'abc123',
          origMtime: 1700000100,
          lastModified: '2026-12-31T12:00:00Z',
          etag: 'etag-seg-2',
          segmentId: 'sess-01',
          segmentIndex: 2,
          segmentTotal: 3,
          segmentOffset: 8_000_000_000,
          totalSize: 20_000_000_000,
          totalSha256: 'fullsha',
        },
      ],
      history: [],
      quota: {
        ...DEFAULT_QUOTA,
        usedStorageBytes: 8_000_000_000,
        checkedAt: 1700000300,
      },
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText('huge.iso')).toBeInTheDocument();
    });
    expect(screen.getByText('分段 2/3')).toBeInTheDocument();
  });

  it('handles GitHub release update status pills and manual update check/apply in Settings', async () => {
    const user = userEvent.setup();
    const { emit, checkForUpdateSpy, applyUpdateSpy } = setupBridgeMock({
      version: 'v1.1.0',
    });

    checkForUpdateSpy.mockResolvedValue({
      ...DEFAULT_UPDATE_STATUS,
      state: 'available',
      currentVersion: 'v1.1.0',
      latestVersion: 'v1.2.0',
      releaseUrl: 'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
      assetName: 'r2sync-darwin-arm64.zip',
      message: '发现新版本 v1.2.0',
      checkedAt: 1700001000,
    });

    applyUpdateSpy.mockResolvedValue({
      ...DEFAULT_UPDATE_STATUS,
      state: 'waiting_idle',
      currentVersion: 'v1.1.0',
      latestVersion: 'v1.2.0',
      releaseUrl: 'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
      assetName: 'r2sync-darwin-arm64.zip',
      message: '已校验完成，等待当前同步任务结束后自动更新',
      checkedAt: 1700001020,
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId('app-version-badge')).toHaveTextContent('v1.1.0');
    });

    // Emit available update status -> top-bar update pill shows
    act(() => {
      emit<UpdateStatus>('update:status', {
        ...DEFAULT_UPDATE_STATUS,
        state: 'available',
        currentVersion: 'v1.1.0',
        latestVersion: 'v1.2.0',
        releaseUrl: 'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
        assetName: 'r2sync-darwin-arm64.zip',
        message: '发现新版本 v1.2.0',
        checkedAt: 1700001000,
      });
    });

    const updatePill = await screen.findByTestId('header-update-pill');
    expect(updatePill).toHaveTextContent(/v1\.2\.0/);

    // Clicking the pill opens Settings
    await user.click(updatePill);
    const dialog = screen.getByRole('dialog');

    const checkBtn = within(dialog).getByRole('button', { name: /立即检查更新/ });
    await user.click(checkBtn);
    expect(checkForUpdateSpy).toHaveBeenCalledTimes(1);

    const applyBtn = await within(dialog).findByRole('button', {
      name: /立即更新/,
    });
    await user.click(applyBtn);
    expect(applyUpdateSpy).toHaveBeenCalledTimes(1);

    // Emit waiting_idle status -> both top-bar pill and Settings reflect waiting_idle
    act(() => {
      emit<UpdateStatus>('update:status', {
        ...DEFAULT_UPDATE_STATUS,
        state: 'waiting_idle',
        currentVersion: 'v1.1.0',
        latestVersion: 'v1.2.0',
        releaseUrl: 'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
        assetName: 'r2sync-darwin-arm64.zip',
        message: '已校验完成，等待当前同步任务结束后自动更新',
        checkedAt: 1700001050,
      });
    });

    await waitFor(() => {
      expect(screen.getByTestId('header-update-pill')).toHaveTextContent(
        /待空闲更新/,
      );
      expect(
        within(dialog).getByText(/等待当前同步任务结束后自动更新/),
      ).toBeInTheDocument();
    });
  });

  it('opens release URL through bridge.openExternalUrl using Wails BrowserOpenURL with window.open fallback', async () => {
    const user = userEvent.setup();
    setupBridgeMock({
      version: 'v1.1.0',
      updateStatus: {
        state: 'available',
        currentVersion: 'v1.1.0',
        latestVersion: 'v1.2.0',
        releaseUrl: 'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
        assetName: 'r2sync-darwin-arm64.zip',
        message: '发现新版本 v1.2.0',
        checkedAt: 1700001000,
      },
    });
    const openExternalSpy = vi
      .spyOn(bridge, 'openExternalUrl')
      .mockImplementation(() => {});

    render(<App />);
    await user.click(await screen.findByTestId('header-update-pill'));
    const dialog = screen.getByRole('dialog');
    const releaseBtn = within(dialog).getByRole('button', {
      name: /查看 Release/,
    });
    await user.click(releaseBtn);
    expect(openExternalSpy).toHaveBeenCalledWith(
      'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
    );

    // Exercise real bridge.openExternalUrl implementation directly.
    openExternalSpy.mockRestore();
    const browserOpenSpy = vi.fn();
    const windowOpenSpy = vi.spyOn(window, 'open').mockImplementation(() => null);
    const origRuntime = window.runtime;
    window.runtime = {
      EventsOn: () => () => {},
      EventsOff: () => {},
      BrowserOpenURL: browserOpenSpy,
    };
    try {
      bridge.openExternalUrl('https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0');
      expect(browserOpenSpy).toHaveBeenCalledWith(
        'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
      );
      expect(windowOpenSpy).not.toHaveBeenCalled();

      // Reject non-http(s) URLs.
      bridge.openExternalUrl('javascript:alert(1)');
      expect(browserOpenSpy).toHaveBeenCalledTimes(1);

      // Fallback to window.open when BrowserOpenURL is unavailable.
      window.runtime = undefined;
      bridge.openExternalUrl('https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0');
      expect(windowOpenSpy).toHaveBeenCalledWith(
        'https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0',
        '_blank',
        'noopener,noreferrer',
      );
    } finally {
      window.runtime = origRuntime;
      windowOpenSpy.mockRestore();
    }
  });

  it('configures custom transfer part size via presets, free input, and validates 5~512 MiB range', async () => {
    const user = userEvent.setup();
    setupBridgeMock({
      config: {
        partSizeMb: 0,
      },
    });

    const saveConfigSpy = vi.spyOn(bridge, 'saveConfig');
    const testConnSpy = vi
      .spyOn(bridge, 'testConnection')
      .mockResolvedValue({
        ...DEFAULT_QUOTA,
        checkedAt: 1700002000,
      });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId('app-version-badge')).toBeInTheDocument();
    });

    // 1. Opening Settings defaults 传输分片模式 to "auto" and hides 自定义分片大小 (MiB)
    await user.click(screen.getByRole('button', { name: /打开设置/ }));
    let dialog = screen.getByRole('dialog');

    const modeSelect = within(dialog).getByRole('combobox', {
      name: '传输分片模式',
    });
    expect(modeSelect).toHaveValue('auto');
    expect(
      within(modeSelect).getByRole('option', {
        name: '自动（默认 16~64 MiB）',
      }),
    ).toBeInTheDocument();
    expect(
      within(modeSelect).getByRole('option', {
        name: '自定义（5~512 MiB）',
      }),
    ).toBeInTheDocument();
    expect(
      within(dialog).queryByLabelText('自定义分片大小 (MiB)'),
    ).not.toBeInTheDocument();

    // 2. Switching 传输分片模式 to "custom" reveals 自定义分片大小 (MiB) defaulted to "64" plus preset buttons
    await user.selectOptions(modeSelect, 'custom');
    const customInput = within(dialog).getByLabelText('自定义分片大小 (MiB)');
    expect(customInput).toHaveValue('64');

    for (const preset of [8, 16, 32, 64, 128, 256]) {
      expect(
        within(dialog).getByRole('button', { name: `${preset} MiB` }),
      ).toBeInTheDocument();
    }

    // 3. Invalid inputs ("", "4", "513", "16.5", "-8") reject both 测试连接并查额度 and 保存设置
    const expectedValidationMsg =
      '自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）';

    for (const invalidVal of ['', '4', '513', '16.5', '-8']) {
      await user.clear(customInput);
      if (invalidVal !== '') {
        await user.type(customInput, invalidVal);
      }

      await user.click(
        within(dialog).getByRole('button', { name: /测试连接并查额度/ }),
      );
      expect(within(dialog).getByText(expectedValidationMsg)).toBeInTheDocument();
      expect(testConnSpy).not.toHaveBeenCalled();

      await user.click(within(dialog).getByRole('button', { name: /保存设置/ }));
      expect(within(dialog).getByText(expectedValidationMsg)).toBeInTheDocument();
      expect(saveConfigSpy).not.toHaveBeenCalled();
      expect(screen.getByRole('dialog')).toBeInTheDocument();
    }

    // Boundary values 5 and 512 pass validation for 测试连接并查额度
    for (const validBoundary of [5, 512]) {
      await user.clear(customInput);
      await user.type(customInput, String(validBoundary));
      await user.click(
        within(dialog).getByRole('button', { name: /测试连接并查额度/ }),
      );
      await waitFor(() => {
        expect(testConnSpy).toHaveBeenLastCalledWith(
          expect.objectContaining({ partSizeMb: validBoundary }),
        );
      });
      expect(
        within(dialog).queryByText(expectedValidationMsg),
      ).not.toBeInTheDocument();
    }

    // 4. Clicking preset 16 MiB updates input to "16", then typing "24" and saving calls saveConfig with partSizeMb: 24
    await user.click(within(dialog).getByRole('button', { name: '16 MiB' }));
    expect(customInput).toHaveValue('16');

    await user.clear(customInput);
    await user.type(customInput, '24');
    await user.click(within(dialog).getByRole('button', { name: /保存设置/ }));

    await waitFor(() => {
      expect(saveConfigSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          partSizeMb: 24,
        }),
      );
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    // 5. Re-opening Settings when config.partSizeMb === 24 initializes in "custom" mode with "24", and switching back to "auto" saves partSizeMb: 0
    saveConfigSpy.mockClear();
    await user.click(screen.getByRole('button', { name: /打开设置/ }));
    dialog = screen.getByRole('dialog');

    const reopenedModeSelect = within(dialog).getByRole('combobox', {
      name: '传输分片模式',
    });
    expect(reopenedModeSelect).toHaveValue('custom');
    expect(within(dialog).getByLabelText('自定义分片大小 (MiB)')).toHaveValue(
      '24',
    );

    await user.selectOptions(reopenedModeSelect, 'auto');
    expect(
      within(dialog).queryByLabelText('自定义分片大小 (MiB)'),
    ).not.toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: /保存设置/ }));

    await waitFor(() => {
      expect(saveConfigSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          partSizeMb: 0,
        }),
      );
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
  });
});
