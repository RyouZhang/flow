package logic

import (
	"time"

	"github.com/RyouZhang/async-go/v2"
	"github.com/RyouZhang/flow/v2"
)

type reduceBucket struct {
	batch    []*flow.Message
	deadline time.Time
}

// Reduce batches incoming messages by count (MaxSize) and/or elapsed time
// (MaxWait), optionally partitioned into independent buckets via GroupBy.
// All remaining tail batches are flushed cleanly when the input closes.
type Reduce struct {
	// Configuration
	fn      func(batch []*flow.Message, emit func(*flow.Message) error) error
	groupFn func(*flow.Message) string
	maxSize int
	maxWait time.Duration
}

// NewReduce creates a batching/reduction Logic (default MaxSize = 1, no MaxWait).
func NewReduce(fn func(batch []*flow.Message, emit func(*flow.Message) error) error) *Reduce {
	return &Reduce{
		fn:      fn,
		maxSize: 1,
	}
}

// GroupBy partitions batching by key so messages with distinct keys accumulate
// and flush independently.
func (r *Reduce) GroupBy(fn func(*flow.Message) string) *Reduce {
	r.groupFn = fn
	return r
}

// MaxSize sets the batch size threshold that triggers an immediate flush.
func (r *Reduce) MaxSize(n int) *Reduce {
	if n > 0 {
		r.maxSize = n
	}
	return r
}

// MaxWait sets the maximum wait duration before a non-empty bucket is flushed.
func (r *Reduce) MaxWait(d time.Duration) *Reduce {
	if d > 0 {
		r.maxWait = d
	}
	return r
}

func (r *Reduce) Bind(in flow.Input, out flow.Output, onErr func(error)) {
	stream := in.Stream()
	if r.fn == nil {
		for range stream {
		}
		return
	}

	emit := func(msg *flow.Message) error {
		if out == nil || msg == nil {
			return nil
		}
		return out.Emit(msg)
	}

	buckets := make(map[string]*reduceBucket)
	var timer *time.Timer
	var timerCh <-chan time.Time

	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerCh = nil
	}

	armTimer := func(d time.Duration) {
		if r.maxWait <= 0 {
			return
		}
		if d < 0 {
			d = 0
		}
		if timer == nil {
			timer = time.NewTimer(d)
		} else {
			stopTimer()
			timer.Reset(d)
		}
		timerCh = timer.C
	}

	flushBucket := func(key string, b *reduceBucket) {
		delete(buckets, key)
		r.handle(b.batch, emit, onErr)
		if len(buckets) == 0 {
			stopTimer()
		}
	}

	flushExpired := func() {
		now := time.Now()
		var nextDeadline time.Time
		for key, b := range buckets {
			if !now.Before(b.deadline) {
				delete(buckets, key)
				r.handle(b.batch, emit, onErr)
			} else if nextDeadline.IsZero() || b.deadline.Before(nextDeadline) {
				nextDeadline = b.deadline
			}
		}
		if !nextDeadline.IsZero() {
			armTimer(time.Until(nextDeadline))
		}
	}

	defer func() {
		stopTimer()
		for key, b := range buckets {
			delete(buckets, key)
			r.handle(b.batch, emit, onErr)
		}
	}()

	for {
		select {
		case msg, ok := <-stream:
			if !ok {
				return
			}
			key := ""
			if r.groupFn != nil {
				var err error
				key, err = async.Safety(func() (string, error) {
					return r.groupFn(msg), nil
				})
				if err != nil {
					if onErr != nil {
						onErr(err)
					}
					continue
				}
			}

			b, exists := buckets[key]
			if !exists {
				b = &reduceBucket{
					batch:    make([]*flow.Message, 0, r.maxSize),
					deadline: time.Now().Add(r.maxWait),
				}
				buckets[key] = b
				if timerCh == nil {
					armTimer(r.maxWait)
				}
			}
			b.batch = append(b.batch, msg)
			if len(b.batch) >= r.maxSize {
				flushBucket(key, b)
			}

		case <-timerCh:
			timerCh = nil
			flushExpired()
		}
	}
}

func (r *Reduce) handle(batch []*flow.Message, emit func(*flow.Message) error, onErr func(error)) {
	_, err := async.Safety(func() (struct{}, error) {
		return struct{}{}, r.fn(batch, emit)
	})
	if err != nil && onErr != nil {
		onErr(err)
	}
}
