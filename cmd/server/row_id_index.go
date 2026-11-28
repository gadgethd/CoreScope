package main

// SQLite row IDs tend to arrive in contiguous runs. Store just a pointer per
// row in those runs. Holes, old rows and widely separated IDs share one sparse
// map, so the maximum row ID never determines the allocation. Callers use the
// same PacketStore lock as for the other indexes.
const (
	rowIDPageShift = 7
	rowIDPageSize  = 1 << rowIDPageShift
)

type rowIDPage[T any] struct {
	values *[rowIDPageSize]*T
	count  int
}

type rowIDIndex[T any] struct {
	pages  map[int]rowIDPage[T]
	sparse map[int]*T
	count  int
}

func (idx *rowIDIndex[T]) get(id int) *T {
	if page := idx.pages[id>>rowIDPageShift]; page.values != nil {
		return page.values[id&(rowIDPageSize-1)]
	}
	return idx.sparse[id]
}

// set indexes a non-nil row, replacing any previous pointer for this ID.
func (idx *rowIDIndex[T]) set(id int, value *T) {
	if idx.pages == nil {
		idx.pages = make(map[int]rowIDPage[T])
		idx.sparse = make(map[int]*T)
	}
	key := id >> rowIDPageShift
	page := idx.pages[key]
	if page.values != nil {
		slot := &page.values[id&(rowIDPageSize-1)]
		if *slot == nil {
			page.count++
			idx.count++
			idx.pages[key] = page
		}
		*slot = value
		return
	}
	if idx.sparse[id] != nil {
		idx.sparse[id] = value
		return
	}
	idx.sparse[id] = value
	page.count++
	idx.count++
	if page.count == rowIDPageSize/2 {
		page.values = new([rowIDPageSize]*T)
		base := key << rowIDPageShift
		for offset := range page.values {
			if ptr := idx.sparse[base+offset]; ptr != nil {
				page.values[offset] = ptr
				delete(idx.sparse, base+offset)
			}
		}
	}
	idx.pages[key] = page
}

func (idx *rowIDIndex[T]) remove(id int) {
	key := id >> rowIDPageShift
	page := idx.pages[key]
	if page.values == nil {
		if idx.sparse[id] == nil {
			return
		}
		delete(idx.sparse, id)
	} else {
		slot := &page.values[id&(rowIDPageSize-1)]
		if *slot == nil {
			return
		}
		*slot = nil
		// Demote well below the promotion threshold so alternating inserts
		// and evictions cannot repeatedly allocate a page.
		if page.count-1 == rowIDPageSize/4 {
			base := key << rowIDPageShift
			for offset, ptr := range page.values {
				if ptr != nil {
					idx.sparse[base+offset] = ptr
				}
			}
			page.values = nil
		}
	}
	idx.count--
	page.count--
	if page.count == 0 {
		delete(idx.pages, key)
	} else {
		idx.pages[key] = page
	}
}

func (idx *rowIDIndex[T]) all(yield func(int, *T) bool) {
	for id, ptr := range idx.sparse {
		if !yield(id, ptr) {
			return
		}
	}
	for key, page := range idx.pages {
		if page.values == nil {
			continue
		}
		base := key << rowIDPageShift
		for offset, ptr := range page.values {
			if ptr != nil && !yield(base+offset, ptr) {
				return
			}
		}
	}
}
