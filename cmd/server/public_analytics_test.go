package main

import (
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
