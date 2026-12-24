package logic

import (
	"sync"

	"github.com/RyouZhang/async-go/v2"
	"github.com/RyouZhang/flow/v2"
)

// Basic is the default Logic with competitive consumption:
//   - Default concurrency is 1 (strictly in-order); Concurrency(n) runs n competing workers
//   - When fn == nil, acts as pass-through (forwarding messages directly to Output)
//   - Supports 1->0 (filter), 1->1 (transform), 1->N (split), and terminal Sink (Output == nil)
type Basic struct {
	// Configuration
	fn          func(msg *flow.Message, emit func(*flow.Message) error) error
	concurrency int
}

// NewBasic creates a Basic Logic (fn == nil acts as pass-through).
func NewBasic(fn func(msg *flow.Message, emit func(*flow.Message) error) error) *Basic {
	return &Basic{
		fn:          fn,
		concurrency: 1,
	}
}

// Concurrency sets the number of competing worker goroutines (<= 1 runs inline).
func (b *Basic) Concurrency(n int) *Basic {
	if n > 0 {
		b.concurrency = n
	}
	return b
}

func (b *Basic) Bind(in flow.Input, out flow.Output, onErr func(error)) {
	stream := in.Stream()
	emit := func(msg *flow.Message) error {
		if out == nil || msg == nil {
			return nil
		}
		return out.Emit(msg)
	}

	if b.concurrency <= 1 {
		for msg := range stream {
			b.handle(msg, emit, onErr)
		}
		return
	}

	sem := make(chan struct{}, b.concurrency)
	var wg sync.WaitGroup
	for msg := range stream {
		sem <- struct{}{}
		wg.Add(1)
		go func(m *flow.Message) {
			defer func() {
				<-sem
				wg.Done()
			}()
			b.handle(m, emit, onErr)
		}(msg)
	}
	wg.Wait()
}

func (b *Basic) handle(msg *flow.Message, emit func(*flow.Message) error, onErr func(error)) {
	if b.fn == nil {
		if err := emit(msg); err != nil && onErr != nil {
			onErr(err)
		}
		return
	}
	_, err := async.Safety(func() (struct{}, error) {
		return struct{}{}, b.fn(msg, emit)
	})
	if err != nil && onErr != nil {
		onErr(err)
	}
}
