import type {
  AppEventName,
  Config,
  DownloaderViewData,
  LocalFileItem,
  QuotaSnapshot,
  TaskProgress,
} from './types';
import {
  SAFE_CLASS_A_LIMIT_OPS,
  SAFE_CLASS_B_LIMIT_OPS,
  SAFE_STORAGE_LIMIT_BYTES,
} from './types';

interface WailsGoApp {
  GetConfig(): Promise<Config>;
  SaveConfig(cfg: Config): Promise<void>;
  SetAutomation(
    autoUpload: boolean,
    autoDownload: boolean,
    pollIntervalSec: number,
  ): Promise<Config>;
  SelectDirectory(): Promise<string>;
  OpenSyncDirectory(): Promise<void>;
  TestConnection(cfg: Config): Promise<QuotaSnapshot>;
  RefreshQuota(): Promise<QuotaSnapshot>;
  GetLocalFiles(): Promise<LocalFileItem[]>;
  GetRemoteAndHistory(): Promise<DownloaderViewData>;
  StartUpload(relPaths: string[]): Promise<void>;
  StartDownload(): Promise<void>;
  CancelTask(): Promise<void>;
  GetTaskProgress(): Promise<TaskProgress>;
}

interface WailsRuntime {
  EventsOn(eventName: string, callback: (...data: unknown[]) => void): () => void;
  EventsOff(eventName: string, ...additionalEventNames: string[]): void;
}

declare global {
  interface Window {
    go?: {
      app?: {
        App?: WailsGoApp;
      };
    };
    runtime?: WailsRuntime;
  }
}

export interface AppBridge {
  getConfig(): Promise<Config>;
  saveConfig(cfg: Config): Promise<void>;
  setAutomation(
    autoUpload: boolean,
    autoDownload: boolean,
    pollIntervalSec: number,
  ): Promise<Config>;
  selectDirectory(): Promise<string>;
  openSyncDirectory(): Promise<void>;
  testConnection(cfg: Config): Promise<QuotaSnapshot>;
  refreshQuota(): Promise<QuotaSnapshot>;
  getLocalFiles(): Promise<LocalFileItem[]>;
  getRemoteAndHistory(): Promise<DownloaderViewData>;
  startUpload(relPaths: string[]): Promise<void>;
  startDownload(): Promise<void>;
  cancelTask(): Promise<void>;
  getTaskProgress(): Promise<TaskProgress>;
  onEvent<T = unknown>(
    eventName: AppEventName,
    handler: (payload: T) => void,
  ): () => void;
}

export const DEFAULT_CONFIG: Config = {
  role: 'uploader',
  syncDir: '',
  accountId: '',
  accessKeyId: '',
  secretAccessKey: '',
  bucketName: '',
  prefix: 'sync-relay/',
  cfApiToken: '',
  autoUpload: false,
  autoDownload: false,
  pollIntervalSec: 60,
};

export const DEFAULT_QUOTA: QuotaSnapshot = {
  usedStorageBytes: 0,
  safeStorageBytes: SAFE_STORAGE_LIMIT_BYTES,
  usedClassAOps: 0,
  safeClassAOps: SAFE_CLASS_A_LIMIT_OPS,
  usedClassBOps: 0,
  safeClassBOps: SAFE_CLASS_B_LIMIT_OPS,
  relayPendingObjects: [],
  analyticsVerified: true,
  notice: '',
  checkedAt: 0,
};

export const DEFAULT_PROGRESS: TaskProgress = {
  active: false,
  role: 'uploader',
  phase: 'idle',
  currentFile: '',
  bytesDone: 0,
  bytesTotal: 0,
  speedBps: 0,
  queueCompleted: 0,
  queueTotal: 0,
  queueRemaining: 0,
  message: '',
  lastError: '',
};

function getWailsApp(): WailsGoApp | undefined {
  return typeof window !== 'undefined' ? window.go?.app?.App : undefined;
}

function getWailsRuntime(): WailsRuntime | undefined {
  return typeof window !== 'undefined' ? window.runtime : undefined;
}

export const bridge: AppBridge = {
  async getConfig() {
    const api = getWailsApp();
    if (!api) return { ...DEFAULT_CONFIG };
    return api.GetConfig();
  },
  async saveConfig(cfg: Config) {
    const api = getWailsApp();
    if (!api) return;
    return api.SaveConfig(cfg);
  },
  async setAutomation(
    autoUpload: boolean,
    autoDownload: boolean,
    pollIntervalSec: number,
  ) {
    const api = getWailsApp();
    if (!api) {
      return {
        ...DEFAULT_CONFIG,
        autoUpload,
        autoDownload,
        pollIntervalSec,
      };
    }
    return api.SetAutomation(autoUpload, autoDownload, pollIntervalSec);
  },
  async selectDirectory() {
    const api = getWailsApp();
    if (!api) return '';
    return api.SelectDirectory();
  },
  async openSyncDirectory() {
    const api = getWailsApp();
    if (!api) return;
    return api.OpenSyncDirectory();
  },
  async testConnection(cfg: Config) {
    const api = getWailsApp();
    if (!api) return { ...DEFAULT_QUOTA };
    return api.TestConnection(cfg);
  },
  async refreshQuota() {
    const api = getWailsApp();
    if (!api) return { ...DEFAULT_QUOTA };
    return api.RefreshQuota();
  },
  async getLocalFiles() {
    const api = getWailsApp();
    if (!api) return [];
    return api.GetLocalFiles();
  },
  async getRemoteAndHistory() {
    const api = getWailsApp();
    if (!api) {
      return {
        pending: [],
        history: [],
        quota: { ...DEFAULT_QUOTA },
      };
    }
    return api.GetRemoteAndHistory();
  },
  async startUpload(relPaths: string[]) {
    const api = getWailsApp();
    if (!api) return;
    return api.StartUpload(relPaths);
  },
  async startDownload() {
    const api = getWailsApp();
    if (!api) return;
    return api.StartDownload();
  },
  async cancelTask() {
    const api = getWailsApp();
    if (!api) return;
    return api.CancelTask();
  },
  async getTaskProgress() {
    const api = getWailsApp();
    if (!api) return { ...DEFAULT_PROGRESS };
    return api.GetTaskProgress();
  },
  onEvent<T = unknown>(
    eventName: AppEventName,
    handler: (payload: T) => void,
  ): () => void {
    const rt = getWailsRuntime();
    if (!rt?.EventsOn) {
      return () => {};
    }
    const off = rt.EventsOn(eventName, (...args: unknown[]) => {
      handler(args[0] as T);
    });
    return () => {
      if (typeof off === 'function') {
        off();
      } else if (rt.EventsOff) {
        rt.EventsOff(eventName);
      }
    };
  },
};
