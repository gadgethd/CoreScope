package main

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestPublicAnalyticsCoverage(t *testing.T) {
	now := time.Now().UTC()
	store := &PacketStore{retentionHours: 168, hotStartupHours: 2}
	day := now.Add(-24 * time.Hour).Format(time.RFC3339)
	if store.indexCovers(day) {
		t.Fatal("ordinary store must preserve retained reads")
	}
	store.configurePublicIndex()
	if !store.indexCovers(day) || store.hotStartupHours != 0 {
		t.Fatal("projection must load its full window")
	}
	if store.indexCovers("") || store.indexCovers(now.Add(-30*24*time.Hour).Format(time.RFC3339)) {
		t.Fatal("unbounded and older history require archive reads")
	}
	store.evictedThrough = now.Add(-time.Hour).Format(time.RFC3339)
	if store.indexCovers(day) {
		t.Fatal("evicted data requires archive reads")
	}
	small := &PacketStore{retentionHours: 168, hotStartupHours: 2, maxMemoryMB: 64}
	small.configurePublicIndex()
	if small.indexCovers(day) || small.hotStartupHours != 2 {
		t.Fatal("memory-capped stores must preserve their startup budget")
	}
}

func TestPublicDetailIndex(t *testing.T) {
	srv, router := setupTestServer(t)
	defer srv.db.Close()
	store := srv.store
	store.retentionHours = 168
	store.oldestLoaded = time.Now().UTC().Add(-168 * time.Hour).Format(time.RFC3339)
	store.configurePublicIndex()

	check := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", "/api/"+path, nil))
		if w.Code != want {
			t.Errorf("%s returned %d, want %d", path, w.Code, want)
		}
	}
	const node = "nodes/aabbccdd11223344"
	store.pathHopReady.Store(false)
	check(node+"/paths", 503)
	store.pathHopReady.Store(true)
	check(node+"/paths", 200)

	// Closing the archive makes an accidental full history scan observable.
	store.getCachedNodesAndPM()
	if err := srv.db.Close(); err != nil {
		t.Fatal(err)
	}
	const bulk = "analytics/subpaths-bulk?groups=2-2:50"
	store.subpathReady.Store(false)
	check(bulk+"&window=24h", 503)
	store.subpathReady.Store(true)
	check(bulk+"&window=24h", 200)
	check("analytics/subpaths?window=24h", 200)
	check(bulk+"&window=30d", 500)
	check(bulk, 500)
	check("observers/clock-skew", 200)
	check("nodes/clock-skew", 200)
	check("nodes/unknown/clock-skew", 404)
	check("observers/obs1/analytics?days=7", 200)
	check("observers/obs1/analytics?days=8", 500)
}
