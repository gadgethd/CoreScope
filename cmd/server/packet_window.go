package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/url"
	"sync"
	"time"
)

// Hold only ordered transmission IDs between HTTP reads. Each projection
// generation has its own Server, hence its own windows. No SQLite transaction
// or response payload is held for an idle browser.
type packetWindow struct {
	ids     []int
	total   int
	scope   string
	expires time.Time
}

type packetWindows struct {
	mu      sync.Mutex
	windows map[string]packetWindow
}

var errPacketWindow = errors.New("packet window expired or changed")

func windowScope(params url.Values) string {
	params.Del("cursor")
	params.Del("offset")
	params.Del("limit")
	return params.Encode()
}

func (w *packetWindows) remember(ids []int, total int, scope string) string {
	var random [16]byte
	rand.Read(random[:])
	token := hex.EncodeToString(random[:])
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.windows == nil {
		w.windows = make(map[string]packetWindow)
	}
	now := time.Now()
	var oldest string
	for k, entry := range w.windows {
		if !now.Before(entry.expires) {
			delete(w.windows, k)
			continue
		}
		if oldest == "" || entry.expires.Before(w.windows[oldest].expires) {
			oldest = k
		}
	}
	if len(w.windows) >= 16 {
		delete(w.windows, oldest)
	}
	w.windows[token] = packetWindow{ids: ids, total: total, scope: scope, expires: now.Add(5 * time.Minute)}
	return token
}

func (w *packetWindows) get(token, scope string) (packetWindow, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	entry, ok := w.windows[token]
	return entry, ok && entry.scope == scope && time.Now().Before(entry.expires)
}

func (s *Server) continuePacketWindow(ctx context.Context, entry packetWindow, q PacketQuery, grouped bool) (*PacketResult, error) {
	if q.Offset < 0 || q.Offset >= len(entry.ids) {
		return nil, errPacketWindow
	}
	ids := entry.ids[q.Offset:min(q.Offset+q.Limit, len(entry.ids))]
	cols, join, err := s.db.observationRadioSQL(ctx)
	if err != nil {
		return nil, err
	}
	read, err := s.db.conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer read.Rollback()
	return s.db.hydratePacketPage(ctx, read, q, grouped, cols, join, ids, entry.total)
}
