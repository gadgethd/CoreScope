package main

type graphPacketGroup struct {
	origin       *StoreTx
	observations []*StoreObs
}

// For a single observation with no authoritative origin, the graph only needs
// the observation pointer. Group bits preserve packet order when those rows
// are interleaved with multi-observation, origin-bearing and empty packets.
type graphSnapshot struct {
	singles   []*StoreObs
	groups    []graphPacketGroup
	groupBits []uint64
}

// Only ADVERT and ANON_REQ identify the origin with a full public key (#1777).
func graphPacketOrigin(tx *StoreTx) *StoreTx {
	if tx.PayloadType != nil && (*tx.PayloadType == PayloadADVERT || *tx.PayloadType == PayloadANON_REQ) {
		return tx
	}
	return nil
}

func (s *PacketStore) neighborGraphSnapshot() graphSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var snapshot graphSnapshot
	n := len(s.packets)
	snapshot.groupBits = make([]uint64, (n+63)/64)
	groups := 0
	for i, tx := range s.packets {
		if len(tx.Observations) != 1 || graphPacketOrigin(tx) != nil {
			snapshot.groupBits[i/64] |= 1 << (i % 64)
			groups++
		}
	}
	// Allocate the final sizes before copying any pointers. Appends under
	// s.mu never change the elements covered by a captured slice header.
	snapshot.singles = make([]*StoreObs, 0, n-groups)
	snapshot.groups = make([]graphPacketGroup, 0, groups)
	for i, tx := range s.packets {
		if snapshot.groupBits[i/64]&(1<<(i%64)) != 0 {
			snapshot.groups = append(snapshot.groups, graphPacketGroup{graphPacketOrigin(tx), tx.Observations})
		} else {
			snapshot.singles = append(snapshot.singles, tx.Observations[0])
		}
	}
	return snapshot
}

func (s graphSnapshot) packets(yield func(*StoreTx, []*StoreObs) bool) {
	single, group := 0, 0
	for i := range len(s.singles) + len(s.groups) {
		if s.groupBits[i/64]&(1<<(i%64)) != 0 {
			p := s.groups[group]
			if !yield(p.origin, p.observations) {
				return
			}
			group++
		} else {
			if !yield(nil, s.singles[single:single+1:single+1]) {
				return
			}
			single++
		}
	}
}
