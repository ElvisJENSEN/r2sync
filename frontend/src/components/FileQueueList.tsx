import {
  CheckCircle,
  Clock,
  CloudDownload,
  FileText,
  Inbox,
} from 'lucide-react';
import { useState } from 'react';
import type {
  DownloadRecord,
  LocalFileItem,
  ObjectMeta,
  Role,
} from '../types';
import { formatTransferBytes } from './TaskProgressCard';

export type UploaderFilterTab = 'unsynced' | 'synced' | 'all';
export type DownloaderFilterTab = 'pending' | 'history';

interface FileQueueListProps {
  role: Role;
  localFiles: LocalFileItem[];
  checkedPaths: Set<string>;
  onTogglePath: (relPath: string) => void;
  onSelectBatch: (relPaths: string[], checked: boolean) => void;
  remotePending: ObjectMeta[];
  downloadHistory: DownloadRecord[];
  activeFile: string;
}

function renderUploaderStatusBadge(item: LocalFileItem, isCurrentActive: boolean) {
  if (isCurrentActive && item.status !== 'waiting_remote') {
    return (
      <span className="rounded bg-sky-100 px-1.5 py-0.5 text-[10.5px] font-medium text-sky-700">
        传输中
      </span>
    );
  }

  switch (item.status) {
    case 'writing':
      return (
        <span className="rounded bg-amber-100 px-1.5 py-0.5 text-[10.5px] font-medium text-amber-800">
          本地写入中
        </span>
      );
    case 'waiting_remote':
      return (
        <span className="rounded bg-indigo-100 px-1.5 py-0.5 text-[10.5px] font-medium text-indigo-700">
          等待异地接收
        </span>
      );
    case 'synced':
      return (
        <span className="rounded bg-emerald-100 px-1.5 py-0.5 text-[10.5px] font-medium text-emerald-800">
          已同步
        </span>
      );
    default:
      return (
        <span className="rounded bg-slate-100 px-1.5 py-0.5 text-[10.5px] font-medium text-slate-600">
          待同步
        </span>
      );
  }
}

function formatUnixTimestamp(ts: number): string {
  if (!ts) return '';
  const d = new Date(ts * 1000);
  const mm = String(d.getMonth() + 1).padStart(2, '0');
  const dd = String(d.getDate()).padStart(2, '0');
  const hh = String(d.getHours()).padStart(2, '0');
  const mi = String(d.getMinutes()).padStart(2, '0');
  return `${mm}-${dd} ${hh}:${mi}`;
}

export function FileQueueList({
  role,
  localFiles,
  checkedPaths,
  onTogglePath,
  onSelectBatch,
  remotePending,
  downloadHistory,
  activeFile,
}: FileQueueListProps) {
  const [uploaderTab, setUploaderTab] = useState<UploaderFilterTab>('unsynced');
  const [downloaderTab, setDownloaderTab] =
    useState<DownloaderFilterTab>('pending');

  if (role === 'uploader') {
    const unsyncedList = localFiles.filter((f) => f.status !== 'synced');
    const syncedList = localFiles.filter((f) => f.status === 'synced');

    const visibleFiles =
      uploaderTab === 'unsynced'
        ? unsyncedList
        : uploaderTab === 'synced'
          ? syncedList
          : localFiles;

    const selectableVisible = visibleFiles.filter(
      (f) => f.status !== 'writing' && f.status !== 'waiting_remote',
    );

    return (
      <section className="mx-3.5 my-2.5 flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border border-slate-200 bg-white shadow-sm">
        {/* Filter tabs header */}
        <div className="flex shrink-0 items-center justify-between border-b border-slate-100 bg-slate-50/70 px-2.5 py-1.5">
          <div role="tablist" aria-label="文件筛选" className="flex items-center gap-1">
            {(
              [
                { id: 'unsynced', label: '待同步', count: unsyncedList.length },
                { id: 'synced', label: '已同步', count: syncedList.length },
                { id: 'all', label: '全部', count: localFiles.length },
              ] as const
            ).map((tab) => {
              const selected = uploaderTab === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  onClick={() => setUploaderTab(tab.id)}
                  className={`inline-flex items-center gap-1 rounded px-2 py-1 text-xs font-medium transition-colors ${
                    selected
                      ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-200/80'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  <span>{tab.label}</span>
                  <span className="rounded-full bg-slate-100 px-1.5 text-[10px] text-slate-600 tabular-nums">
                    {tab.count}
                  </span>
                </button>
              );
            })}
          </div>

          {selectableVisible.length > 0 && (
            <div className="flex items-center gap-1.5 text-[11px]">
              <button
                type="button"
                onClick={() =>
                  onSelectBatch(
                    selectableVisible.map((f) => f.relPath),
                    true,
                  )
                }
                className="text-sky-600 hover:text-sky-800"
              >
                全选
              </button>
              <span className="text-slate-300">|</span>
              <button
                type="button"
                onClick={() =>
                  onSelectBatch(
                    selectableVisible.map((f) => f.relPath),
                    false,
                  )
                }
                className="text-slate-500 hover:text-slate-700"
              >
                清空
              </button>
            </div>
          )}
        </div>

        {/* Scrollable file rows */}
        <div className="min-h-0 flex-1 overflow-y-auto divide-y divide-slate-100">
          {visibleFiles.length === 0 ? (
            <div className="flex h-full min-h-[140px] flex-col items-center justify-center px-4 text-center text-xs text-slate-400">
              <Inbox className="mb-1.5 h-6 w-6 text-slate-300" />
              <span>
                {uploaderTab === 'unsynced'
                  ? '暂无待同步文件（已同步文件可在「已同步」或「全部」中手动勾选二次同步）'
                  : '当前筛选列表为空'}
              </span>
            </div>
          ) : (
            visibleFiles.map((item) => {
              const disabled =
                item.status === 'writing' || item.status === 'waiting_remote';
              const isChecked = checkedPaths.has(item.relPath);
              const isCurrentActive = activeFile === item.relPath;

              return (
                <label
                  key={item.relPath}
                  data-testid={`file-row-${item.relPath}`}
                  className={`flex cursor-pointer items-center gap-2.5 px-3 py-2 text-xs transition-colors hover:bg-slate-50/90 ${
                    disabled ? 'cursor-default opacity-80' : ''
                  } ${isChecked ? 'bg-sky-50/35' : ''}`}
                >
                  <input
                    type="checkbox"
                    checked={isChecked}
                    disabled={disabled}
                    onChange={() => onTogglePath(item.relPath)}
                    aria-label={`选择 ${item.relPath}`}
                    className="h-3.5 w-3.5 shrink-0 rounded border-slate-300 text-sky-600 focus:ring-sky-500 disabled:opacity-40"
                  />

                  <FileText className="h-3.5 w-3.5 shrink-0 text-slate-400" />

                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-1.5">
                      <span
                        className="truncate font-medium text-slate-800"
                        title={item.relPath}
                      >
                        {item.relPath}
                      </span>
                      {item.localModified && (
                        <span className="shrink-0 rounded border border-amber-200 bg-amber-50 px-1 py-0.5 text-[10px] font-medium text-amber-700">
                          本地有更新
                        </span>
                      )}
                    </div>
                  </div>

                  <span className="shrink-0 text-[11px] text-slate-500 tabular-nums">
                    {formatTransferBytes(item.size)}
                  </span>

                  <div className="shrink-0">
                    {renderUploaderStatusBadge(item, isCurrentActive)}
                  </div>
                </label>
              );
            })
          )}
        </div>
      </section>
    );
  }

  // Downloader view
  return (
    <section className="mx-3.5 my-2.5 flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border border-slate-200 bg-white shadow-sm">
      <div className="flex shrink-0 items-center justify-between border-b border-slate-100 bg-slate-50/70 px-2.5 py-1.5">
        <div role="tablist" aria-label="接收列表筛选" className="flex items-center gap-1">
          <button
            type="button"
            role="tab"
            aria-selected={downloaderTab === 'pending'}
            onClick={() => setDownloaderTab('pending')}
            className={`inline-flex items-center gap-1 rounded px-2 py-1 text-xs font-medium transition-colors ${
              downloaderTab === 'pending'
                ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-200/80'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <span>R2 待接收</span>
            <span className="rounded-full bg-slate-100 px-1.5 text-[10px] text-slate-600 tabular-nums">
              {remotePending.length}
            </span>
          </button>

          <button
            type="button"
            role="tab"
            aria-selected={downloaderTab === 'history'}
            onClick={() => setDownloaderTab('history')}
            className={`inline-flex items-center gap-1 rounded px-2 py-1 text-xs font-medium transition-colors ${
              downloaderTab === 'history'
                ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-200/80'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            <span>已接收清理记录</span>
            <span className="rounded-full bg-slate-100 px-1.5 text-[10px] text-slate-600 tabular-nums">
              {downloadHistory.length}
            </span>
          </button>
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto divide-y divide-slate-100">
        {downloaderTab === 'pending' ? (
          remotePending.length === 0 ? (
            <div className="flex h-full min-h-[140px] flex-col items-center justify-center px-4 text-center text-xs text-slate-400">
              <CloudDownload className="mb-1.5 h-6 w-6 text-slate-300" />
              <span>R2 中转桶内暂无待拉取文件</span>
            </div>
          ) : (
            remotePending.map((obj) => {
              const isSegmented =
                (obj.segmentTotal ?? 0) >= 2 && (obj.segmentIndex ?? 0) > 0;
              return (
                <div
                  key={obj.key}
                  className="flex items-center gap-2 px-3 py-2 text-xs"
                >
                  <CloudDownload className="h-3.5 w-3.5 shrink-0 text-sky-600" />
                  <div className="flex min-w-0 flex-1 items-center gap-1.5">
                    <span
                      className="truncate font-medium text-slate-800"
                      title={obj.relPath}
                    >
                      {obj.relPath}
                    </span>
                    {isSegmented && (
                      <span className="shrink-0 rounded bg-indigo-100 px-1.5 py-0.5 text-[10.5px] font-medium text-indigo-700 tabular-nums">
                        分段 {obj.segmentIndex}/{obj.segmentTotal}
                      </span>
                    )}
                  </div>
                  <span
                    className="shrink-0 text-[11px] text-slate-500 tabular-nums"
                    title={
                      obj.totalSize && obj.totalSize > obj.size
                        ? `当前分段 ${formatTransferBytes(obj.size)} / 整文件 ${formatTransferBytes(obj.totalSize)}`
                        : undefined
                    }
                  >
                    {formatTransferBytes(obj.size)}
                  </span>
                  <span className="shrink-0 rounded bg-sky-100 px-1.5 py-0.5 text-[10.5px] font-medium text-sky-700">
                    {activeFile === obj.relPath ? '下载中' : '待拉取清理'}
                  </span>
                </div>
              );
            })
          )
        ) : downloadHistory.length === 0 ? (
          <div className="flex h-full min-h-[140px] flex-col items-center justify-center px-4 text-center text-xs text-slate-400">
            <Clock className="mb-1.5 h-6 w-6 text-slate-300" />
            <span>暂无历史接收与清理记录</span>
          </div>
        ) : (
          downloadHistory.map((rec, idx) => (
            <div
              key={`${rec.relPath}-${rec.completedAt}-${idx}`}
              className="flex items-center gap-2 px-3 py-2 text-xs"
            >
              <CheckCircle className="h-3.5 w-3.5 shrink-0 text-emerald-600" />
              <div className="min-w-0 flex-1">
                <div
                  className="truncate font-medium text-slate-800"
                  title={rec.relPath}
                >
                  {rec.relPath}
                </div>
                <div className="text-[10.5px] text-slate-400 tabular-nums">
                  {formatUnixTimestamp(rec.completedAt)}
                  {rec.sha256 ? ` · SHA256 ${rec.sha256.slice(0, 8)}` : ''}
                </div>
              </div>
              <span className="shrink-0 text-[11px] text-slate-500 tabular-nums">
                {formatTransferBytes(rec.size)}
              </span>
              <span className="shrink-0 rounded bg-emerald-100 px-1.5 py-0.5 text-[10.5px] font-medium text-emerald-800">
                已清理 R2
              </span>
            </div>
          ))
        )}
      </div>
    </section>
  );
}
