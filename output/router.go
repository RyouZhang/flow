package output

import (
	"errors"

	"github.com/RyouZhang/flow/v2"
)

// Router is the exclusive top-to-bottom conditional-routing Output module:
//   - Evaluates subscribers in subscription order (AND chain per subscriber;
//     no filter matches everything, acting as a default branch when added last)
//   - Delivers to the FIRST matching subscriber; drops the message if none match
//   - Close() closes every subscribed channel to cascade shutdown
type Router struct {
	// Configuration
	bufSize int

	// Subscribers (evaluated top-to-bottom)
	subs []*subscriber
}

// NewRouter creates a Router Output with downstream channel buffer depth bufSize
// (defaults to flow.DefaultBufferSize when bufSize <= 0).
func NewRouter(bufSize int) *Router {
	if bufSize <= 0 {
		bufSize = flow.DefaultBufferSize
	}
	return &Router{bufSize: bufSize}
}

func (r *Router) Subscribe(opts ...flow.SubOption) <-chan *flow.Message {
	sub := newSubscriber(r.bufSize, opts)
	r.subs = append(r.subs, sub)
	return sub.ch
}

func (r *Router) Emit(msg *flow.Message) error {
	if msg == nil {
		return nil
	}

	var errs []error
	for _, sub := range r.subs {
		matched, err := sub.match(msg)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if matched {
			if err := sub.send(msg); err != nil {
				errs = append(errs, err)
			}
			return errors.Join(errs...)
		}
	}
	return errors.Join(errs...)
}

func (r *Router) Close() {
	for _, sub := range r.subs {
		close(sub.ch)
	}
}
