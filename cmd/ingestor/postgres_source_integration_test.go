package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// An explicitly configured disposable PostgreSQL fixture is required. Each
// test owns a schema; no existing source/database rows are changed.
func corePostgresFixture(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_CORE_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_CORE_DATABASE_URL is not configured")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") {
		t.Fatal("PostgreSQL fixture must use a loopback URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("core_f07_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE SCHEMA "` + schema + `"`); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		if _, err := admin.Exec(`DROP SCHEMA "` + schema + `" CASCADE`); err != nil {
			t.Error(err)
		}
		admin.Close()
	})
	_, err = db.Exec(`
		CREATE TABLE packets (observation_id uuid, time timestamptz, topic text,
		  raw_hex text, snr double precision, rssi double precision, payload jsonb,
		  rx_node_id text, network text, src_node_id text, path_hashes text[], path_hash_size_bytes integer);
		CREATE TABLE nodes (public_key text, name text);
		CREATE TABLE ingest_observation_ledger (seq bigserial PRIMARY KEY,
		  observation_id uuid UNIQUE, observed_at timestamptz);
		CREATE TABLE ingest_observation_ledger_coverage (singleton boolean PRIMARY KEY, version integer);`)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func readCoreLedgerFixture(t *testing.T, db *sql.DB, state pgSourceState) []pgRow {
	t.Helper()
	private := false // Authority filtering is tested separately under F01.
	query, args := buildPgLedgerBatchQuery(PostgresSource{RequirePublicVisibility: &private}, state, 100)
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	page, err := scanPgRows(rows, true)
	if err != nil {
		t.Fatal(err)
	}
	return page.records
}

// A full candidate page can contain only ledger entries whose packet is
// absent or lacks raw data. Coverage and policy fences may block progress;
// filtered rows within a ready page must not block later eligible packets.
func TestCoreLedgerProgressAcrossFilteredPages(t *testing.T) {
	db := corePostgresFixture(t)
	_, err := db.Exec(`
		CREATE TABLE public_visibility_state(singleton boolean PRIMARY KEY, generation bigint);
		CREATE TABLE packet_visibility_materialization_state(singleton boolean PRIMARY KEY, visibility_generation bigint);
		CREATE TABLE privacy_rematerialization_queue(status text);
		CREATE FUNCTION meshcore_path_is_valid(text[],integer) RETURNS boolean LANGUAGE SQL AS 'SELECT true';
		CREATE FUNCTION meshcore_path_matches_private(text,text,text,text[],integer) RETURNS boolean LANGUAGE SQL AS $$ SELECT COALESCE($3 = 'excluded-fixture', false) $$;
		INSERT INTO public_visibility_state VALUES(true,1);
		INSERT INTO packet_visibility_materialization_state VALUES(true,1);
		INSERT INTO ingest_observation_ledger(observation_id,observed_at)
		SELECT md5(i::text)::uuid, '2020-01-01Z'::timestamptz FROM generate_series(1,6) i;
		INSERT INTO packets(observation_id,time,topic,raw_hex,src_node_id)
		SELECT observation_id, observed_at, 'test', CASE seq WHEN 2 THEN '' WHEN 3 THEN 'AA' WHEN 4 THEN 'CC' WHEN 6 THEN 'BB' END,
		       CASE seq WHEN 4 THEN 'excluded-fixture' END
		FROM ingest_observation_ledger WHERE seq IN (2,3,4,6);`)
	if err != nil {
		t.Fatal(err)
	}
	read := func(state pgSourceState) pgPage {
		t.Helper()
		query, args := buildPgLedgerBatchQuery(PostgresSource{}, state, 2)
		rows, err := db.Query(query, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		page, err := scanPgRows(rows, true)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	exec := func(query string) {
		t.Helper()
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	state := pgSourceState{PolicyGeneration: 1, LastTime: "2019-01-01T00:00:00Z", LastObsID: pgZeroObsID}
	if page := read(state); page.scanned != 0 {
		t.Fatal("advanced without ledger coverage")
	}
	exec("INSERT INTO ingest_observation_ledger_coverage VALUES(true,1)")
	exec("INSERT INTO privacy_rematerialization_queue VALUES('pending')")
	if page := read(state); page.scanned != 0 {
		t.Fatal("advanced during rematerialization")
	}
	exec("DELETE FROM privacy_rematerialization_queue")
	exec("UPDATE public_visibility_state SET generation=2")
	if page := read(state); page.scanned != 0 {
		t.Fatal("advanced past a materialization generation mismatch")
	}
	exec("UPDATE packet_visibility_materialization_state SET visibility_generation=2")
	page := read(state)
	if page.scanned != 2 || len(page.records) != 0 || page.lastSeq != 2 {
		t.Fatalf("empty page scanned=%d records=%d seq=%d", page.scanned, len(page.records), page.lastSeq)
	}
	next := page.nextState(state)
	if next.LastObsID != state.LastObsID || next.LastTime != state.LastTime || next.PolicyGeneration != state.PolicyGeneration {
		t.Fatal("filtered page changed packet or policy state")
	}
	for i, seq := range []int64{3, 6} {
		page = read(next)
		if page.scanned != 2 || len(page.records) != 1 || page.records[0].Seq != seq || page.lastSeq != int64(4+2*i) {
			t.Fatalf("unexpected page after %d", next.LastSeq)
		}
		next = page.nextState(next)
	}
	if page = read(next); page.scanned != 0 || len(page.records) != 0 {
		t.Fatal("replayed a drained page")
	}
}

func ingestCorePGFixture(t *testing.T, store *Store, batch []pgRow) {
	t.Helper()
	for _, row := range batch {
		payload, err := json.Marshal(pgEnvelope{Raw: row.RawHex,
			Timestamp: row.Time.UTC().Format(time.RFC3339Nano), Direction: row.Direction})
		if err != nil {
			t.Fatal(err)
		}
		if err := handleMessage(store, "complete", MQTTSource{PreserveEnvelopeTime: true, MaxEnvelopePastDays: -1},
			&pgMessage{topic: row.Topic, payload: payload, obsID: row.ObsID}, nil, nil, &Config{}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestF07RealLedgerHistoricalCoverageLateCommitAndCursorLoss(t *testing.T) {
	db := corePostgresFixture(t)
	const raw = "0A00D69FD7A5A7475DB07337749AE61FA53A4788E976"
	const oldID = "77777777-7777-4777-8777-777777777777"
	const lateID = "88888888-8888-4888-8888-888888888888"
	insert := func(id string, observed time.Time) {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.Exec("SELECT pg_advisory_xact_lock(hashtext('meshcore:packet-batch-writer'))"); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(`INSERT INTO packets (observation_id, time, topic, raw_hex, network)
		  VALUES ($1, $2, 'meshcore/ZZZ/complete-observer/packets', $3, 'ukmesh');`, id, observed, raw); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(`INSERT INTO ingest_observation_ledger (observation_id, observed_at) VALUES ($1, $2)`, id, observed); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	insert(oldID, time.Now().Add(-24*time.Hour))
	if batch := readCoreLedgerFixture(t, db, pgSourceState{}); len(batch) != 0 {
		t.Fatal("an incomplete historical backfill must not authorize a completeness cursor")
	}
	if _, err := db.Exec(`INSERT INTO ingest_observation_ledger_coverage VALUES (TRUE, 1)`); err != nil {
		t.Fatal(err)
	}
	store := newTestStore(t)
	batch := readCoreLedgerFixture(t, db, pgSourceState{})
	if len(batch) != 1 || batch[0].ObsID != oldID {
		t.Fatalf("historical coverage: %+v", batch)
	}
	ingestCorePGFixture(t, store, batch)
	cursorPath := filepath.Join(t.TempDir(), "cursor.json")
	cursor := pgSourceState{LastSeq: batch[0].Seq}
	if err := savePgSourceState(cursorPath, cursor); err != nil {
		t.Fatal(err)
	}
	// Late commit is older than all consumed observations, independent of
	// elapsed Redis retention. The fixture has no Redis copy to fall back to.
	insert(lateID, time.Now().Add(-48*time.Hour))
	batch = readCoreLedgerFixture(t, db, cursor)
	if len(batch) != 1 || batch[0].ObsID != lateID {
		t.Fatalf("late observation skipped: %+v", batch)
	}
	ingestCorePGFixture(t, store, batch)
	if err := os.Remove(cursorPath); err != nil {
		t.Fatal(err)
	}
	if _, ok := loadPgSourceState(cursorPath); ok {
		t.Fatal("lost cursor unexpectedly restored")
	}
	ingestCorePGFixture(t, store, readCoreLedgerFixture(t, db, pgSourceState{}))
	var count, identities int
	if err := store.db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT id) FROM observations`).Scan(&count, &identities); err != nil {
		t.Fatal(err)
	}
	if count != 2 || identities != 2 {
		t.Fatalf("cursor reset duplicated or lost observations: count=%d identities=%d", count, identities)
	}
}
