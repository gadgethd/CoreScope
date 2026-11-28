package main

import (
	"maps"
	"math"
	"runtime"
	"testing"
)

func TestRowIDIndexMatchesMapAcrossPageTransitions(t *testing.T) {
	var index rowIDIndex[int]
	want := map[int]*int{}
	values := [2]int{1, 2}
	put := func(id, value int) {
		index.set(id, &values[value])
		want[id] = &values[value]
	}
	check := func() {
		t.Helper()
		if index.count != len(want) || !maps.Equal(want, maps.Collect(index.all)) {
			t.Fatalf("row ID index disagrees with map at %d rows", len(want))
		}
		for id, ptr := range want {
			if index.get(id) != ptr {
				t.Fatalf("row %d has the wrong pointer", id)
			}
		}
	}
	// Include large gaps, the SQLite integer boundaries on this host, zero,
	// and two adjacent dense pages populated in reverse order.
	for _, id := range []int{math.MinInt, math.MaxInt, -34001, 34001} {
		put(id, 0)
	}
	for id := rowIDPageSize - 1; id >= -rowIDPageSize; id-- {
		put(id, 0)
		put(id, 1)
	}
	check()
	if len(index.sparse) != 4 || len(index.pages) != 6 {
		t.Fatalf("expected two dense pages and four isolated rows, got %d pages and %d sparse rows", len(index.pages), len(index.sparse))
	}
	// Keep one entry in each dense page. Both pages must release their arrays.
	for id := -rowIDPageSize + 1; id < rowIDPageSize-1; id++ {
		index.remove(id)
		index.remove(id)
		delete(want, id)
		if index.get(id) != nil {
			t.Fatalf("deleted row %d is still visible", id)
		}
	}
	check()
	if len(index.sparse) != len(want) {
		t.Fatal("partly evicted pages retained their dense arrays")
	}
	for id := range want {
		index.remove(id)
		delete(want, id)
	}
	check()
	if len(index.pages) != 0 {
		t.Fatal("empty pages survived eviction")
	}
}

func BenchmarkRetainedRowIDIndex(b *testing.B) {
	const rows = 650000
	var value int
	b.Run("map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			index := make(map[int]*int, rows)
			for id := range rows {
				index[id] = &value
			}
			runtime.KeepAlive(index)
		}
	})
	b.Run("paged", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var index rowIDIndex[int]
			for id := range rows {
				index.set(id, &value)
			}
			runtime.KeepAlive(index)
		}
	})
}
