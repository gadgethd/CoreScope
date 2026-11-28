package main

import (
	"runtime"
	"slices"
	"testing"
)

func TestGraphSnapshotKeepsOriginsOrderAndOriginalObservations(t *testing.T) {
	store := &PacketStore{}
	const size = 135
	wantObservations := make([][]*StoreObs, size)
	wantOrigins := make([]*StoreTx, size)
	advert, anon := int(PayloadADVERT), int(PayloadANON_REQ)
	for i := range size {
		tx := &StoreTx{ID: i, Observations: make([]*StoreObs, 1, 3)}
		tx.Observations[0] = &StoreObs{ID: i}
		switch i {
		case 1, 63, 129:
			tx.PayloadType = &advert
			wantOrigins[i] = tx
		case 64:
			tx.PayloadType = &anon
			tx.Observations = append(tx.Observations, &StoreObs{ID: size + i})
			wantOrigins[i] = tx
		case 65, 130:
			tx.Observations = append(tx.Observations, &StoreObs{ID: size + i})
		case 127:
			tx.Observations = nil
		}
		wantObservations[i] = slices.Clone(tx.Observations)
		store.packets = append(store.packets, tx)
	}
	snapshot := store.neighborGraphSnapshot()
	if len(snapshot.singles) != size-7 || len(snapshot.groups) != 7 {
		t.Fatalf("unexpected snapshot layout: %d single observations and %d groups", len(snapshot.singles), len(snapshot.groups))
	}
	// Ingest appends under the store lock. Most appends deliberately reuse
	// the backing array. They must stay out of an already captured graph.
	for _, tx := range store.packets {
		tx.Observations = append(tx.Observations, &StoreObs{ID: -1})
	}
	store.packets = nil
	i := 0
	for origin, observations := range snapshot.packets {
		if origin != wantOrigins[i] || !slices.Equal(observations, wantObservations[i]) {
			t.Fatalf("wrong origin or observations at position %d", i)
		}
		i++
	}
	if i != size {
		t.Fatalf("visited %d packets, want %d", i, size)
	}
}

func BenchmarkNeighborGraphSnapshot(b *testing.B) {
	// Repeated packet pointers keep setup small while measuring the snapshot
	// allocation for a full retained store. Include multi-hearing and origin
	// packets among the common single-hearing packets.
	observation := &StoreObs{}
	one := &StoreTx{Observations: []*StoreObs{observation}}
	multiple := &StoreTx{Observations: []*StoreObs{observation, observation}}
	advert := int(PayloadADVERT)
	origin := &StoreTx{PayloadType: &advert, Observations: []*StoreObs{observation}}
	store := &PacketStore{packets: make([]*StoreTx, 650000)}
	for i := range store.packets {
		store.packets[i] = one
		switch i % 100 {
		case 0:
			store.packets[i] = multiple
		case 1:
			store.packets[i] = origin
		}
	}
	b.Run("sliceHeaders", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			store.mu.RLock()
			packets := make([]graphPacketGroup, len(store.packets))
			for i, tx := range store.packets {
				packets[i] = graphPacketGroup{origin: tx, observations: tx.Observations}
			}
			store.mu.RUnlock()
			runtime.KeepAlive(packets)
		}
	})
	b.Run("compact", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			packets := store.neighborGraphSnapshot()
			runtime.KeepAlive(packets)
		}
	})
}
