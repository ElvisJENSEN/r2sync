export type Role = 'uploader' | 'downloader';

export interface Config {
  role: Role;
  syncDir: string;
  accountId: string;
  accessKeyId: string;
  secretAccessKey: string;
  bucketName: string;
  prefix: string;
  cfApiToken: string;
  autoUpload: boolean;
  autoDownload: boolean;
  pollIntervalSec: number;
  uploadConcurrency: number;
  partSizeMb: number;
  autoUpdate: boolean;
  githubRepo: string;
}

export interface ObjectMeta {
  key: string;
  relPath: string;
  size: number;
  sha256: string;
  origMtime: number;
  lastModified: string;
  etag: string;
  segmentId?: string;
  segmentIndex?: number;
  segmentTotal?: number;
  segmentOffset?: number;
  totalSize?: number;
  totalSha256?: string;
}

export interface QuotaSnapshot {
  usedStorageBytes: number;
  safeStorageBytes: number;
  usedClassAOps: number;
  safeClassAOps: number;
  usedClassBOps: number;
  safeClassBOps: number;
  relayPendingObjects: ObjectMeta[];
  analyticsVerified: boolean;
  notice: string;
  checkedAt: number;
}

export interface RiskBlockedEvent {
  reasons: string[];
  snapshot: QuotaSnapshot;
  estStorageDelta: number;
  estClassADelta: number;
  estClassBDelta: number;
  config?: Config;
}

export type LocalFileStatus = 'writing' | 'pending' | 'waiting_remote' | 'synced';

export interface LocalFileItem {
  relPath: string;
  size: number;
  mtime: number;
  status: LocalFileStatus;
  localModified: boolean;
  defaultChecked: boolean;
}

export interface DownloadRecord {
  relPath: string;
  size: number;
  sha256: string;
  completedAt: number;
}

export interface DownloaderViewData {
  pending: ObjectMeta[];
  history: DownloadRecord[];
  quota: QuotaSnapshot;
}

export type TaskPhase =
  | 'idle'
  | 'preflight'
  | 'hashing'
  | 'uploading'
  | 'waiting_remote'
  | 'downloading'
  | 'verifying_cleaning'
  | 'completed'
  | 'error';

export interface TaskProgress {
  active: boolean;
  role: Role;
  phase: TaskPhase;
  currentFile: string;
  bytesDone: number;
  bytesTotal: number;
  speedBps: number;
  queueCompleted: number;
  queueTotal: number;
  queueRemaining: number;
  segmentIndex: number;
  segmentTotal: number;
  uploadThreads: number;
  message: string;
  lastError: string;
}

export type UpdateState =
  | 'idle'
  | 'checking'
  | 'up_to_date'
  | 'available'
  | 'downloading'
  | 'waiting_idle'
  | 'applying'
  | 'manual_required'
  | 'error';

export interface UpdateStatus {
  state: UpdateState;
  currentVersion: string;
  latestVersion: string;
  releaseUrl: string;
  releaseNotes: string;
  assetName: string;
  downloadedBytes: number;
  totalBytes: number;
  message: string;
  checkedAt: number;
}

export type AppEventName =
  | 'task:progress'
  | 'quota:updated'
  | 'files:changed'
  | 'risk:blocked'
  | 'config:updated'
  | 'update:status';

export const SAFE_STORAGE_LIMIT_BYTES = 9_500_000_000;
export const SAFE_CLASS_A_LIMIT_OPS = 950_000;
export const SAFE_CLASS_B_LIMIT_OPS = 9_500_000;
export const DECIMAL_GB = 1_000_000_000;

export const MIN_PART_SIZE_MB = 5;
export const MAX_PART_SIZE_MB = 512;
export const PART_SIZE_PRESETS_MB = [8, 16, 32, 64, 128, 256] as const;
