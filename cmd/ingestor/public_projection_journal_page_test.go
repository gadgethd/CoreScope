package main

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestPublicProjectionIncompleteJournalPageRemainsUnpublished(t *testing.T) {
	resetScopeMatchCounters(t)
	store, err := OpenStore(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	policy := &corePublicPolicy{generation: 1, fingerprint: "test"}
	projection, err := newCorePublicProjection(store, func(context.Context) (*corePublicPolicy, error) {
		return policy, nil
	}, applyReplayFixture, 30)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(pgEnvelope{Raw: "0A00D69FD7A5A7475DB07337749AE61FA53A4788E976", Timestamp: time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	records := make([]publicProjectionRecord, publicProjectionReplayBatchSize+2)
	for i := range records {
		records[i] = publicProjectionRecord{ObservationID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1), Topic: "meshcore/ZZZ/journal-fixture/packets", Payload: payload, Network: "ukmesh", Tag: "journal", Source: MQTTSource{PreserveEnvelopeTime: true, MaxEnvelopePastDays: -1}}
	}
	valid := records[len(records)-1].ObservationID
	records[len(records)-1].ObservationID = "invalid"
	if err := projection.Batch(context.Background(), records); err == nil {
		t.Fatal("incomplete page was accepted")
	}
	counts := func(journal, observed, ready int) {
		t.Helper()
		var j, o, r int
		err := store.db.QueryRow("SELECT (SELECT count(*) FROM public_projection_journal), (SELECT count(*) FROM observations), ready FROM public_projection_state WHERE singleton=1").Scan(&j, &o, &r)
		if err != nil || j != journal || o != observed || r != ready {
			t.Fatalf("journal=%d observations=%d ready=%d err=%v", j, o, r, err)
		}
	}
	counts(publicProjectionReplayBatchSize, 0, 0)
	records[len(records)-1].ObservationID = valid
	if err := projection.Batch(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	counts(len(records), len(records), 1)
}
