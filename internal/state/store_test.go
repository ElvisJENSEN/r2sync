package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestStoreFileLifecycleAndMonthlyOps(t *testing.T) {
	tmpDir := t.TempDir()
	storePath := filepath.Join(tmpDir, "state", "store.json")

	store, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	syncRoot := filepath.Join(tmpDir, "sync-root")
	uncleanRoot := syncRoot + string(filepath.Separator) + "."

	waitingRec := FileRecord{
		RelPath:     `sub\archive.tar.gz`,
		Status:      StatusWaitingRemote,
		SyncedSize:  104857600,
		SyncedMtime: 1735369200,
		SHA256:      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		RemoteKey:   "sync-relay/files/sub/archive.tar.gz",
		UpdatedAt:   1735369210,
	}

	if err := store.UpsertFile(uncleanRoot, waitingRec); err != nil {
		t.Fatalf("UpsertFile(waiting_remote) failed: %v", err)
	}

	gotRec, ok := store.GetFile(syncRoot, "sub/archive.tar.gz")
	if !ok {
		t.Fatalf("expected GetFile to find normalized record")
	}
	if gotRec.RelPath != "sub/archive.tar.gz" {
		t.Fatalf("expected normalized RelPath %q, got %q", "sub/archive.tar.gz", gotRec.RelPath)
	}
	if gotRec.Status != StatusWaitingRemote {
		t.Fatalf("expected status %q, got %q", StatusWaitingRemote, gotRec.Status)
	}

	waitingList := store.ListWaitingRemote(syncRoot)
	if len(waitingList) != 1 || waitingList[0].RelPath != "sub/archive.tar.gz" {
		t.Fatalf("expected 1 waiting_remote record, got %+v", waitingList)
	}

	// Transition to StatusSynced: removed from ListWaitingRemote while preserving metadata.
	syncedRec := gotRec
	syncedRec.Status = StatusSynced
	syncedRec.UpdatedAt = 1735369300
	if err := store.UpsertFile(syncRoot, syncedRec); err != nil {
		t.Fatalf("UpsertFile(synced) failed: %v", err)
	}

	if waitingAfter := store.ListWaitingRemote(syncRoot); len(waitingAfter) != 0 {
		t.Fatalf("expected 0 waiting_remote records after transition to synced, got %+v", waitingAfter)
	}

	gotAfter, ok := store.GetFile(syncRoot, "sub/archive.tar.gz")
	if !ok {
		t.Fatalf("expected synced record to remain in store")
	}
	if gotAfter.Status != StatusSynced ||
		gotAfter.SyncedSize != waitingRec.SyncedSize ||
		gotAfter.SyncedMtime != waitingRec.SyncedMtime ||
		gotAfter.SHA256 != waitingRec.SHA256 {
		t.Fatalf("synced record did not preserve metadata: %+v", gotAfter)
	}

	// Concurrent monthly ops accumulation across goroutines.
	const workers = 20
	const iterations = 5
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iterations)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if _, err := store.AddOps("2026-12", 10, 5); err != nil {
					errCh <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent AddOps failed: %v", err)
	}

	decCounts := store.GetOps("2026-12")
	wantA := int64(workers * iterations * 10)
	wantB := int64(workers * iterations * 5)
	if decCounts.Month != "2026-12" || decCounts.ClassAOps != wantA || decCounts.ClassBOps != wantB {
		t.Fatalf("unexpected 2026-12 counts: got %+v, want Month=2026-12 ClassA=%d ClassB=%d", decCounts, wantA, wantB)
	}

	// Verify no leftover temp files in store directory.
	entries, err := os.ReadDir(filepath.Dir(storePath))
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "store.json" {
		t.Fatalf("expected only store.json in state dir, got %v", entries)
	}

	// Reload from disk and verify identical state.
	reloaded, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore reload failed: %v", err)
	}
	reloadedRec, ok := reloaded.GetFile(syncRoot, "sub/archive.tar.gz")
	if !ok || reloadedRec != gotAfter {
		t.Fatalf("reloaded file record mismatch: ok=%v got=%+v want=%+v", ok, reloadedRec, gotAfter)
	}
	reloadedDec := reloaded.GetOps("2026-12")
	if reloadedDec != decCounts {
		t.Fatalf("reloaded ops mismatch: got %+v, want %+v", reloadedDec, decCounts)
	}

	// Querying a future/unrecorded month returns zero counts.
	janCounts := reloaded.GetOps("2027-01")
	if janCounts.Month != "2027-01" || janCounts.ClassAOps != 0 || janCounts.ClassBOps != 0 {
		t.Fatalf("expected zero counts for 2027-01, got %+v", janCounts)
	}
}

func TestStoreDownloadHistoryAndDefaultPath(t *testing.T) {
	p, err := DefaultStorePath()
	if err != nil {
		t.Fatalf("DefaultStorePath failed: %v", err)
	}
	wantSuffix := filepath.Join("r2sync", "state.json")
	if !strings.HasSuffix(p, wantSuffix) {
		t.Fatalf("expected DefaultStorePath %q to end with %q", p, wantSuffix)
	}

	storePath := filepath.Join(t.TempDir(), "state.json")
	store, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	if empty := store.ListDownloadHistory(10); empty == nil || len(empty) != 0 {
		t.Fatalf("expected empty non-nil history slice, got %#v", empty)
	}

	recs := []DownloadRecord{
		{RelPath: `batch\first.bin`, Size: 100, SHA256: "aaa", CompletedAt: 1000},
		{RelPath: `batch/second.bin`, Size: 200, SHA256: "bbb", CompletedAt: 2000},
		{RelPath: `batch/third.bin`, Size: 300, SHA256: "ccc", CompletedAt: 3000},
	}
	for _, r := range recs {
		if err := store.AddDownloadHistory(r); err != nil {
			t.Fatalf("AddDownloadHistory failed: %v", err)
		}
	}

	top2 := store.ListDownloadHistory(2)
	if len(top2) != 2 || top2[0].RelPath != "batch/third.bin" || top2[1].RelPath != "batch/second.bin" {
		t.Fatalf("expected newest 2 download records first, got %+v", top2)
	}

	reloaded, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	all := reloaded.ListDownloadHistory(0)
	if len(all) != 3 || all[2].RelPath != "batch/first.bin" {
		t.Fatalf("expected all 3 normalized download records on reload, got %+v", all)
	}
}

func TestStoreMultiSegmentRecordPersistence(t *testing.T) {
	tmpDir := t.TempDir()
	storePath := filepath.Join(tmpDir, "state.json")
	syncRoot := filepath.Join(tmpDir, "uploads")

	store, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	const sessionID = "abcd1234-25000000000-1700000000"
	segRec := FileRecord{
		RelPath:         "videos/big.mov",
		Status:          StatusWaitingRemote,
		SyncedSize:      25_000_000_000,
		SyncedMtime:     1700000000,
		SHA256:          "seg2sha256",
		RemoteKey:       "sync-relay/files/videos/big.mov.r2seg.002of004",
		SegmentIndex:    2,
		SegmentTotal:    4,
		SegmentBaseSize: 8_000_000_000,
		SessionID:       sessionID,
		UpdatedAt:       1700000100,
	}
	if err := store.UpsertFile(syncRoot, segRec); err != nil {
		t.Fatalf("UpsertFile segment record failed: %v", err)
	}

	// Verify exact JSON keys persisted.
	raw, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("ReadFile state.json failed: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("Unmarshal state.json failed: %v", err)
	}
	if !strings.Contains(string(raw), `"segmentIndex": 2`) ||
		!strings.Contains(string(raw), `"segmentTotal": 4`) ||
		!strings.Contains(string(raw), `"segmentBaseSize": 8000000000`) ||
		!strings.Contains(string(raw), `"sessionId": "`+sessionID+`"`) {
		t.Fatalf("expected camelCase segment JSON fields in state.json, got:\n%s", string(raw))
	}

	reloaded, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore reload failed: %v", err)
	}
	got, ok := reloaded.GetFile(syncRoot, "videos/big.mov")
	if !ok {
		t.Fatalf("expected reloaded segment record to exist")
	}
	if got != segRec {
		t.Fatalf("reloaded segment record mismatch:\ngot:  %+v\nwant: %+v", got, segRec)
	}

	// Transition to StatusSynced with zeroed segment fields clears persisted cursor and omits keys.
	cleared := FileRecord{
		RelPath:     "videos/big.mov",
		Status:      StatusSynced,
		SyncedSize:  25_000_000_000,
		SyncedMtime: 1700000000,
		SHA256:      "fullsha256",
		RemoteKey:   "",
		UpdatedAt:   1700000200,
	}
	if err := reloaded.UpsertFile(syncRoot, cleared); err != nil {
		t.Fatalf("UpsertFile cleared synced record failed: %v", err)
	}

	rawAfter, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("ReadFile state.json after clear failed: %v", err)
	}
	for _, omittedKey := range []string{`"segmentIndex"`, `"segmentTotal"`, `"segmentBaseSize"`, `"sessionId"`} {
		if strings.Contains(string(rawAfter), omittedKey) {
			t.Errorf("expected %s to be omitted after clearing segment fields, got:\n%s", omittedKey, string(rawAfter))
		}
	}

	finalStore, err := NewStore(storePath)
	if err != nil {
		t.Fatalf("NewStore final reload failed: %v", err)
	}
	gotCleared, ok := finalStore.GetFile(syncRoot, "videos/big.mov")
	if !ok || gotCleared != cleared {
		t.Fatalf("final cleared record mismatch: ok=%v got=%+v want=%+v", ok, gotCleared, cleared)
	}
	if len(finalStore.ListWaitingRemote(syncRoot)) != 0 {
		t.Fatalf("expected no waiting_remote records after final sync")
	}
}
