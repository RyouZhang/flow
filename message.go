package flow

import (
	"context"
	"maps"
	"time"
)

// Message carries a payload along with context, lazy-allocated metadata,
// and creation timestamp (Unix milliseconds).
type Message struct {
	ctx  context.Context
	data any
	meta map[string]any
	ts   int64
}

func NewMessage(ctx context.Context) *Message {
	if ctx == nil {
		ctx = context.Background()
	}
	return &Message{
		ctx: ctx,
		ts:  time.Now().UnixMilli(),
	}
}

// Data extracts the typed payload from msg.
func Data[T any](msg *Message) (T, bool) {
	var zero T
	if msg == nil {
		return zero, false
	}
	v, ok := msg.data.(T)
	return v, ok
}

func (m *Message) Data() any {
	return m.data
}

func (m *Message) SetData(data any) *Message {
	m.data = data
	return m
}

func (m *Message) Context() context.Context {
	if m.ctx == nil {
		return context.Background()
	}
	return m.ctx
}

func (m *Message) Set(key string, val any) *Message {
	if m.meta == nil {
		m.meta = make(map[string]any)
	}
	m.meta[key] = val
	return m
}

func (m *Message) Get(key string) (any, bool) {
	val, ok := m.meta[key]
	return val, ok
}

func (m *Message) Meta() map[string]any {
	return m.meta
}

func (m *Message) Timestamp() int64 {
	return m.ts
}

// Clone copies the Message envelope with a detached context (preserving values
// without inheriting cancellation) and a cloned meta map.
func (m *Message) Clone() *Message {
	if m == nil {
		return nil
	}
	return &Message{
		ctx:  context.WithoutCancel(m.Context()),
		data: m.data,
		meta: maps.Clone(m.meta),
		ts:   m.ts,
	}
}
