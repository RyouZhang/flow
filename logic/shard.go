package logic

import (
	"sync"

	"github.com/RyouZhang/async-go/v2"
	"github.com/RyouZhang/flow/v2"
)

type shardQueue struct {
	mu      sync.Mutex
	queue   []*flow.Message
	head    int
	running bool
}

// push appends msg and reports whether this shard transitioned from idle to running.
func (q *shardQueue) push(msg *flow.Message) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.queue = append(q.queue, msg)
	if q.running {
		return false
	}
	q.running = true
	return true
}

// pop returns the next message, or resets the shard to idle and returns (nil, false).
func (q *shardQueue) pop() (*flow.Message, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head >= len(q.queue) {
		q.queue = nil
		q.head = 0
		q.running = false
		return nil, false
	}
	msg := q.queue[q.head]
	q.queue[q.head] = nil
	q.head++
	if q.head > 64 && q.head*2 >= len(q.queue) {
		q.queue = append([]*flow.Message(nil), q.queue[q.head:]...)
		q.head = 0
	}
	return msg, true
}

// Shard partitions messages by shardFn across up to concurrency independent
// dynamic queues:
//   - Strict FIFO order per shard
//   - Zero head-of-line blocking (a slow shard never stalls other shards)
//   - Lazy self-reclaiming goroutines (idle shards hold 0 goroutines and 0 buffers)
type Shard struct {
	// Configuration
	shardFn     func(*flow.Message) int
	fn          func(msg *flow.Message, emit func(*flow.Message) error) error
	concurrency int
}

// NewShard creates a partitioned concurrent Logic.
func NewShard(
	shardFn func(*flow.Message) int,
	fn func(msg *flow.Message, emit func(*flow.Message) error) error,
) *Shard {
	return &Shard{
		shardFn:     shardFn,
		fn:          fn,
		concurrency: 1,
	}
}

// Concurrency sets the maximum number of shard partitions (<= 1 runs inline).
func (s *Shard) Concurrency(n int) *Shard {
	if n > 0 {
		s.concurrency = n
	}
	return s
}

func (s *Shard) Bind(in flow.Input, out flow.Output, onErr func(error)) {
	stream := in.Stream()
	emit := func(msg *flow.Message) error {
		if out == nil || msg == nil {
			return nil
		}
		return out.Emit(msg)
	}

	if s.concurrency <= 1 || s.shardFn == nil {
		for msg := range stream {
			s.handle(msg, emit, onErr)
		}
		return
	}

	shards := make([]shardQueue, s.concurrency)
	var wg sync.WaitGroup
	for msg := range stream {
		key, err := async.Safety(func() (int, error) {
			return s.shardFn(msg), nil
		})
		if err != nil {
			if onErr != nil {
				onErr(err)
			}
			continue
		}

		q := &shards[int(uint(key)%uint(s.concurrency))]
		if q.push(msg) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					m, ok := q.pop()
					if !ok {
						return
					}
					s.handle(m, emit, onErr)
				}
			}()
		}
	}
	wg.Wait()
}

func (s *Shard) handle(msg *flow.Message, emit func(*flow.Message) error, onErr func(error)) {
	if s.fn == nil {
		if err := emit(msg); err != nil && onErr != nil {
			onErr(err)
		}
		return
	}
	_, err := async.Safety(func() (struct{}, error) {
		return struct{}{}, s.fn(msg, emit)
	})
	if err != nil && onErr != nil {
		onErr(err)
	}
}
