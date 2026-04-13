package buffer

import (
	"container/heap"
	"sync"
)

// Orderable defines a contract for types that can be ordered by a timestamp.
type Orderable interface {
	GetTimestamp() int64
}

// itemHeap is a min-heap of Orderable items, ordered by timestamp.
// It implements the heap.Interface required by the container/heap package.
type itemHeap[T Orderable] []T

func (h itemHeap[T]) Len() int           { return len(h) }
func (h itemHeap[T]) Less(i, j int) bool { return h[i].GetTimestamp() < h[j].GetTimestamp() }
func (h itemHeap[T]) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *itemHeap[T]) Push(x any) {
	*h = append(*h, x.(T))
}

func (h *itemHeap[T]) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[0 : n-1]
	return item
}

// ReorderBuffer is a generic, thread-safe buffer that uses a min-heap
// to efficiently collect and flush items in timestamp-sorted order.
type ReorderBuffer[T Orderable] struct {
	mu    sync.Mutex
	items itemHeap[T]
}

func NewReorderBuffer[T Orderable]() *ReorderBuffer[T] {
	return &ReorderBuffer[T]{
		items: make(itemHeap[T], 0),
	}
}

func (b *ReorderBuffer[T]) Add(item T) {
	b.mu.Lock()
	defer b.mu.Unlock()
	heap.Push(&b.items, item)
}

// Flush efficiently removes and returns all items with a timestamp less than
// or equal to the provided cutoff time. The returned items are guaranteed to be
// sorted by timestamp because they are popped sequentially from the min-heap.
func (b *ReorderBuffer[T]) Flush(cutoff int64) []T {
	b.mu.Lock()
	defer b.mu.Unlock()

	var readyToFlush []T
	for b.items.Len() > 0 && b.items[0].GetTimestamp() <= cutoff {
		item := heap.Pop(&b.items).(T)
		readyToFlush = append(readyToFlush, item)
	}

	return readyToFlush
}

func (b *ReorderBuffer[T]) Size() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.items.Len()
}
