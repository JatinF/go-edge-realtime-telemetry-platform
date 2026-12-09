package queue

import (
	"context"
	"testing"
)

func TestBounded(t *testing.T) {
	q := New[int](2)
	if !q.TryPush(1) || !q.TryPush(2) || q.TryPush(3) {
		t.Fatal("capacity was not enforced")
	}
	if q.Cap() != 2 || q.Len() != 2 {
		t.Fatalf("len %d cap %d", q.Len(), q.Cap())
	}
	v, ok := q.Pop(context.Background())
	if !ok || v != 1 {
		t.Fatalf("pop %d %v", v, ok)
	}
}

func TestPopCancel(t *testing.T) {
	q := New[int](1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := q.Pop(ctx); ok {
		t.Fatal("pop after cancel")
	}
}
