// Package queue is a bounded in-memory buffer. It does not grow.
package queue

import "context"

// Queue holds at most cap items. A full queue rejects the new item.
type Queue[T any] struct {
	ch chan T
}

// New returns a queue. Capacity below 1 becomes 1.
func New[T any](capacity int) *Queue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &Queue[T]{ch: make(chan T, capacity)}
}

// TryPush reports whether the item was stored.
func (q *Queue[T]) TryPush(v T) bool {
	select {
	case q.ch <- v:
		return true
	default:
		return false
	}
}

// Pop waits for an item or for cancellation.
func (q *Queue[T]) Pop(ctx context.Context) (T, bool) {
	var zero T
	select {
	case <-ctx.Done():
		return zero, false
	case v := <-q.ch:
		return v, true
	}
}

// Len is the current depth.
func (q *Queue[T]) Len() int { return len(q.ch) }

// Cap is the configured bound.
func (q *Queue[T]) Cap() int { return cap(q.ch) }
