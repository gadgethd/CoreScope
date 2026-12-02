package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"
)

// One packet observation, including observer metadata.
// This capability must never wrap status/neighbors/client routes: some of
// those deliberately use the base pool rather than the packet executor.
// Existing replay owns a separate NORMAL policy; live observations stay FULL.
func (s *Store) withOwnedObservationFullTx(ctx context.Context, apply func(*Store) error) error {
	if s.replayTx != nil {
		return fmt.Errorf("packet observation requires an unscoped live Store")
	}
	if apply == nil {
		return fmt.Errorf("packet observation callback is nil")
	}
	waitStart := time.Now()
	writerMu.Lock()
	wait := time.Since(waitStart)
	holdStart := time.Now()
	defer func() {
		writerMu.Unlock()
		recordWriterTiming("packet_observation", wait, time.Since(holdStart), "one FULL observation")
	}()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return s.observationAdmissionError("connection", err)
	}
	defer conn.Close()
	var synchronous int
	var journal string
	if err := conn.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
		return s.observationAdmissionError("synchronous", err)
	}
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil {
		return s.observationAdmissionError("journal mode", err)
	}
	if synchronous != 2 || journal != "wal" {
		return fmt.Errorf("packet observation requires existing FULL/WAL, got synchronous=%d journal=%s", synchronous, journal)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		var sqliteErr sqlite3.Error
		admissionErr := s.observationAdmissionError("begin", err)
		if errors.As(err, &sqliteErr) && sqliteErr.Code == sqlite3.ErrBusy {
			return &busyObservationReservation{admissionErr}
		}
		return admissionErr
	}
	defer tx.Rollback()
	if err := ctx.Err(); err != nil {
		return s.observationAdmissionError("context", err)
	}

	// Explicit construction avoids copying mutexes, atomics or backfill owners.
	// replayTx is the transaction/writer-lock capability. Its owner selects
	// FULL live-observation durability or reconstructible replay policy.
	observation := &Store{
		db: s.db, ingestDB: tx, replayTx: tx, path: s.path,
		sampleIntervalSec: s.sampleIntervalSec,
		linkedCompanions:  s.linkedCompanions,
		hopIndexDays:      s.hopIndexDays,
		relayTouched:      s.relayTouched,
	}
	observation.prefixIdx.store(s.prefixIdx.load())
	observation.neighborGraph.store(s.neighborGraph.load())
	observation.advertEvidenceComplete.Store(s.advertEvidenceComplete.Load())
	committed := false
	defer func() {
		// Failed attempts remain observable, but successful-row counters only
		// become visible below, after the durable transaction commits.
		s.Stats.WriteErrors.Add(observation.Stats.WriteErrors.Load())
		if !committed {
			// All relay cache access holds writerMu. Discard speculative cache
			// entries before releasing it so retry cannot skip a rolled-back touch.
			s.relayTouched = nil
		}
	}()
	if err := observation.prepareStatements(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return s.observationAdmissionError("context", err)
	}
	if err := apply(observation); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	s.relayTouched = observation.relayTouched
	for _, counters := range []struct{ dst, src *atomic.Int64 }{
		{&s.Stats.TransmissionsInserted, &observation.Stats.TransmissionsInserted},
		{&s.Stats.ObservationsInserted, &observation.Stats.ObservationsInserted},
		{&s.Stats.DuplicateTransmissions, &observation.Stats.DuplicateTransmissions},
		{&s.Stats.NodeUpserts, &observation.Stats.NodeUpserts},
		{&s.Stats.ObserverUpserts, &observation.Stats.ObserverUpserts},
		{&s.Stats.SignatureDrops, &observation.Stats.SignatureDrops},
		{&s.Stats.ClientUnlinkedDropped, &observation.Stats.ClientUnlinkedDropped},
		{&s.Stats.RelayTouches, &observation.Stats.RelayTouches},
	} {
		counters.dst.Add(counters.src.Load())
	}
	s.Stats.WALCommits.Add(1)
	return nil
}

// Admission fails before a transaction-scoped Store exists, so its error cannot
// be transferred with scoped write statistics. Count it here once, preserving
// the underlying SQLite/context error for callers; downstream SQL owns its own
// error counters.
func (s *Store) observationAdmissionError(operation string, err error) error {
	s.Stats.WriteErrors.Add(1)
	return fmt.Errorf("packet observation %s: %w", operation, err)
}

// A busy BEGIN IMMEDIATE has not executed the packet callback or committed any rows.
type busyObservationReservation struct{ error }

func (e *busyObservationReservation) Unwrap() error { return e.error }

// MQTT jobs enter a FIFO before they reach the SQLite writer. Keep the currently
// accepted packet in that FIFO position while a competing writer owns the lock.
// Replay and cursor-backed sources already have their own retry boundaries.
func (s *Store) writeMQTTObservation(ctx context.Context, apply func(*Store) error) error {
	waiting := false
	for {
		err := s.withOwnedObservationFullTx(ctx, apply)
		var busy *busyObservationReservation
		if !errors.As(err, &busy) {
			return err
		}
		if !waiting {
			log.Print("MQTT packet waiting for SQLite writer reservation")
			waiting = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
