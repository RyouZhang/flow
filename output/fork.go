package output

import (
	"errors"

	"github.com/RyouZhang/flow/v2"
)

// Fork is the fan-out Output module with independent per-subscriber filtering:
//   - Every subscriber evaluates its own WithFilter predicates (no filter = accept all)
//   - Matched subscribers receive the message immediately via sub.send(msg)
//   - Zero-copy by default; individual subscribers can opt into WithDeepCopy
//   - Close() closes every subscribed channel to cascade shutdown
type Fork struct {
	// Configuration
	bufSize int

	// Subscribers (DeepCopy subscribers ordered ahead of zero-copy ones)
	subs []*subscriber
}

// NewFork creates a Fork Output with downstream channel buffer depth bufSize
// (defaults to flow.DefaultBufferSize when bufSize <= 0).
func NewFork(bufSize int) *Fork {
	if bufSize <= 0 {
		bufSize = flow.DefaultBufferSize
	}
	return &Fork{bufSize: bufSize}
}

func (f *Fork) Subscribe(opts ...flow.SubOption) <-chan *flow.Message {
	sub := newSubscriber(f.bufSize, opts)
	if sub.deepCopy != nil {
		f.subs = append([]*subscriber{sub}, f.subs...)
	} else {
		f.subs = append(f.subs, sub)
	}
	return sub.ch
}

func (f *Fork) Emit(msg *flow.Message) error {
	if msg == nil {
		return nil
	}

	var errs []error
	for _, sub := range f.subs {
		ok, err := sub.match(msg)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok {
			continue
		}
		if err := sub.send(msg); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (f *Fork) Close() {
	for _, sub := range f.subs {
		close(sub.ch)
	}
}
