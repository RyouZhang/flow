package input

import (
	"sync/atomic"

	"github.com/RyouZhang/flow/v2"
)

// Basic is the default Receiver Input with fair multi-upstream merge.
// It owns a buffered output channel (depth set in NewBasic). Each Link starts
// forwarding immediately and closes out automatically once the last upstream closes.
type Basic struct {
	out    chan *flow.Message
	active atomic.Int32
}

// NewBasic creates a default Receiver Input with channel buffer depth bufSize
// (defaults to flow.DefaultBufferSize when bufSize <= 0).
func NewBasic(bufSize int) *Basic {
	if bufSize <= 0 {
		bufSize = flow.DefaultBufferSize
	}
	return &Basic{out: make(chan *flow.Message, bufSize)}
}

func (b *Basic) Stream() <-chan *flow.Message {
	return b.out
}

func (b *Basic) Link(ch <-chan *flow.Message) {
	if ch == nil {
		return
	}
	b.active.Add(1)
	go func() {
		for msg := range ch {
			b.out <- msg
		}
		if b.active.Add(-1) == 0 {
			close(b.out)
		}
	}()
}
