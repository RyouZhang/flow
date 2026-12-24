package flow

import (
	"context"
	"testing"
)

func TestMessageCloneAndHelpers(t *testing.T) {
	type ctxKey struct{}
	parentCtx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "req-1"))
	m := NewMessage(parentCtx).SetData(42)
	if m.Context() == nil {
		t.Fatal("expected non-nil context")
	}
	if m.Meta() != nil {
		t.Fatal("expected lazy nil meta map before write")
	}
	if _, ok := m.Get("k"); ok {
		t.Fatal("expected missing meta key")
	}

	m.Set("trace", "t1").Set("n", 1)

	cp := m.Clone()
	cancel()
	if cp.Context().Err() != nil {
		t.Fatalf("cloned context should be detached from parent cancel: %v", cp.Context().Err())
	}
	if cp.Context().Value(ctxKey{}) != "req-1" {
		t.Fatalf("cloned context lost value: %v", cp.Context().Value(ctxKey{}))
	}

	cp.Set("trace", "t2").Set("n", 2).SetData(99)
	if v, _ := m.Get("trace"); v != "t1" {
		t.Fatalf("meta trace mutated: %v", v)
	}
	if v, _ := m.Get("n"); v != 1 {
		t.Fatalf("meta n mutated: %v", v)
	}
	if v, ok := Data[int](m); !ok || v != 42 {
		t.Fatalf("orig data mutated: %v %v", v, ok)
	}
	if v, ok := Data[int](cp); !ok || v != 99 {
		t.Fatalf("cloned data mismatch: %v %v", v, ok)
	}

	var nilMsg *Message
	if nilMsg.Clone() != nil {
		t.Fatal("expected nil Clone on nil Message")
	}
	if _, ok := Data[int](nil); ok {
		t.Fatal("expected false Data on nil Message")
	}
}
