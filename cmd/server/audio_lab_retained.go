package main

import (
	"context"
	"database/sql"

	"github.com/meshcore-analyzer/dbschema"
)

func audioPacket(tx *StoreTx) AudioLabPacket {
	pt := 0
	if tx.PayloadType != nil {
		pt = *tx.PayloadType
	}
	return AudioLabPacket{
		Hash:             strOrNil(tx.Hash),
		RawHex:           strOrNil(tx.RawHex),
		DecodedJSON:      strOrNil(tx.DecodedJSON),
		ObservationCount: max(tx.ObservationCount, 1),
		PayloadType:      pt,
		PathJSON:         strOrNil(tx.displayObservation().PathJSON),
		ObserverID:       strOrNil(tx.displayObservation().ObserverID),
		Timestamp:        strOrNil(tx.FirstSeen),
	}
}

// Read type counts and sample by size from the same snapshot as the observations.
func (db *DB) retainedAudioBuckets(ctx context.Context) (map[string][]AudioLabPacket, error) {
	buckets := make(map[string][]AudioLabPacket)
	err := db.withRetainedSnapshot(ctx, func(read *sql.Tx) error {
		const candidates = " FROM transmissions WHERE raw_hex <> ''"
		rows, err := read.QueryContext(ctx, "SELECT "+dbschema.AudioTypeSQL+", COUNT(*)"+candidates+" GROUP BY "+dbschema.AudioTypeSQL)
		if err != nil {
			return err
		}
		type bucket struct {
			kind  string
			count int
		}
		var groups []bucket
		for rows.Next() {
			var b bucket
			if err := rows.Scan(&b.kind, &b.count); err != nil {
				rows.Close()
				return err
			}
			groups = append(groups, b)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}

		// Each OFFSET stays in the bucket's index range. Never materialize a
		// window or sort the full packet history in the web process.
		lookup, err := read.PrepareContext(ctx, "SELECT id"+candidates+" AND "+dbschema.AudioTypeSQL+" = ? ORDER BY length(raw_hex), id LIMIT 1 OFFSET ?")
		if err != nil {
			return err
		}
		defer lookup.Close()
		type pick struct {
			id   int
			kind string
		}
		var picks []pick
		for _, b := range groups {
			count := min(8, b.count)
			for i := 0; i < count; i++ {
				p := pick{kind: b.kind}
				if err := lookup.QueryRowContext(ctx, b.kind, i*b.count/count).Scan(&p.id); err != nil {
					return err
				}
				picks = append(picks, p)
			}
		}
		for start := 0; start < len(picks); start += retainedPacketBatch {
			batch := picks[start:min(start+retainedPacketBatch, len(picks))]
			ids := make([]int, len(batch))
			for i, p := range batch {
				ids[i] = p.id
			}
			packets, err := db.retainedPacketRows(ctx, read, ids, ", NULL", "", packetHydration{page: true})
			if err != nil {
				return err
			}
			for _, p := range batch {
				tx := packets[p.id].tx
				pickBestObservation(tx)
				buckets[p.kind] = append(buckets[p.kind], audioPacket(tx))
			}
		}
		return nil
	})
	return buckets, err
}
