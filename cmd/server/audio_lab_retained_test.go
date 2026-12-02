package main

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/meshcore-analyzer/dbschema"
)

func TestAudioBucketsRetainSizeQuantilesAfterEviction(t *testing.T) {
	srv, router := setupTestServer(t)
	for i := 0; i < 19; i++ {
		_, err := srv.db.conn.Exec("INSERT INTO transmissions(raw_hex,hash,first_seen,payload_type,decoded_json) VALUES(?,?,?,?,?)", strings.Repeat("AB", 1+i/2), fmt.Sprintf("audio-%d", i), "2026-01-01T00:00:00Z", 3, `{"type":"AUDIO_FIXTURE"}`)
		if err != nil {
			t.Fatal(err)
		}
	}
	srv.store = NewPacketStore(srv.db, nil)
	if err := srv.store.Load(); err != nil {
		t.Fatal(err)
	}
	var resident, retained AudioLabBucketsResponse
	getJSON(t, router, "/api/audio-lab/buckets", &resident)
	srv.store.mu.Lock()
	srv.store.maxMemoryMB = 1
	srv.store.packets = nil
	srv.store.mu.Unlock()
	getJSON(t, router, "/api/audio-lab/buckets", &retained)
	if got := retained.Buckets["AUDIO_FIXTURE"]; len(got) != 8 {
		t.Fatalf("got %d size quantiles", len(got))
	}
	if !reflect.DeepEqual(resident, retained) {
		t.Fatal("retained size quantiles, order or observation metadata differ from resident results")
	}
}

func TestAudioTypeIndexMatchesEveryFirmwareFallback(t *testing.T) {
	db := setupTestDB(t)
	for pt := 0; pt < 16; pt++ {
		want := payloadTypeNames[pt]
		if want == "" {
			want = "UNKNOWN"
		}
		var got string
		query := "SELECT " + dbschema.AudioTypeSQL + " FROM (SELECT ? AS payload_type, ? AS decoded_json)"
		for _, decoded := range []string{"{", `{"type":"UNKNOWN"}`, `{"type":false}`, `{}`} {
			if err := db.conn.QueryRow(query, pt, decoded).Scan(&got); err != nil || got != want {
				t.Fatalf("payload type %d: got %q, want %q, err %v", pt, got, want, err)
			}
		}
	}
}

func TestPacketStoreCeilingPreservesConfiguredRetentionAndSmallerLimits(t *testing.T) {
	cfg := &Config{}
	capPacketStore(cfg, 0)
	if cfg.PacketStore != nil {
		t.Fatal("default changed unconfigured store")
	}
	capPacketStore(cfg, 64)
	if cfg.PacketStore.MaxMemoryMB != 64 {
		t.Fatal("unbounded store did not acquire ceiling")
	}
	cfg.PacketStore.RetentionHours = 7
	cfg.PacketStore.MaxMemoryMB = 16
	capPacketStore(cfg, 64)
	if cfg.PacketStore.MaxMemoryMB != 16 || cfg.PacketStore.RetentionHours != 7 {
		t.Fatal("operator retention or tighter limit changed")
	}
	cfg.PacketStore.MaxMemoryMB = 128
	capPacketStore(cfg, 64)
	if cfg.PacketStore.MaxMemoryMB != 64 {
		t.Fatal("deployment ceiling exceeded")
	}
}
