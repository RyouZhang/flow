package input

import (
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RyouZhang/flow/v2"
)

type prioritySource struct {
	idx int
	ch  <-chan *flow.Message
	ts  int64
}

// Priority is a FIFO-priority Receiver Input (earlier Linked = higher priority)
// with anti-starvation. It owns a buffered output channel (depth set in
// NewPriority) and runs a single dispatch loop that closes out automatically
// once every linked upstream channel has closed.
type Priority struct {
	// Configuration
	maxSpan  time.Duration
	maxCount int

	// Output channel
	out chan *flow.Message

	// Link ingress (synchronized between Link and loop)
	mu      sync.Mutex
	pending []*prioritySource
	nextIdx int
	hasNew  atomic.Bool

	// Dispatch loop state (owned exclusively by loop)
	once   sync.Once
	queues []*prioritySource
}

// NewPriority creates a FIFO-priority Receiver Input with channel buffer depth
// bufSize (defaults to flow.DefaultBufferSize when bufSize <= 0).
func NewPriority(bufSize int) *Priority {
	if bufSize <= 0 {
		bufSize = flow.DefaultBufferSize
	}
	return &Priority{
		out:      make(chan *flow.Message, bufSize),
		maxSpan:  flow.DefaultPriorityMaxSpan,
		maxCount: flow.DefaultPriorityMaxCount,
	}
}

func (p *Priority) MaxSpan(d time.Duration) *Priority {
	if d > 0 {
		p.maxSpan = d
	}
	return p
}

func (p *Priority) MaxCount(n int) *Priority {
	if n > 0 {
		p.maxCount = n
	}
	return p
}

func (p *Priority) Stream() <-chan *flow.Message {
	return p.out
}

func (p *Priority) Link(ch <-chan *flow.Message) {
	if ch == nil {
		return
	}
	p.mu.Lock()
	p.pending = append(p.pending, &prioritySource{
		idx: p.nextIdx,
		ch:  ch,
		ts:  time.Now().UnixMilli(),
	})
	p.nextIdx++
	p.hasNew.Store(true)
	p.mu.Unlock()

	p.once.Do(func() {
		go p.loop()
	})
}

func (p *Priority) drainPending() {
	p.mu.Lock()
	p.queues = append(p.queues, p.pending...)
	p.pending = nil
	p.hasNew.Store(false)
	p.mu.Unlock()
}

func (p *Priority) loop() {
	defer close(p.out)

	var (
		count     int
		idleCount int
	)

	for {
		if p.hasNew.Load() {
			p.drainPending()
		}
		if count >= p.maxCount {
			p.sort(time.Now().UnixMilli())
			count = 0
		}

		if msg, ok := p.poll(); ok {
			p.out <- msg
			count++
			idleCount = 0
			continue
		}
		if len(p.queues) == 0 {
			if p.hasNew.Load() {
				continue
			}
			return
		}

		idleCount++
		if idleCount >= len(p.queues) {
			time.Sleep(time.Millisecond)
			idleCount = 0
		}
	}
}

func (p *Priority) poll() (*flow.Message, bool) {
	now := time.Now().UnixMilli()
	for i := 0; i < len(p.queues); {
		select {
		case msg, ok := <-p.queues[i].ch:
			if !ok {
				p.queues = slices.Delete(p.queues, i, i+1)
				continue
			}
			p.queues[i].ts = now
			return msg, true
		default:
			p.queues[i].ts = now
			i++
		}
	}
	return nil, false
}

func (p *Priority) sort(nowMs int64) {
	spanMs := p.maxSpan.Milliseconds()
	score := func(s *prioritySource) int {
		if nowMs-s.ts > spanMs {
			return s.idx - 2
		}
		return s.idx
	}
	sort.Slice(p.queues, func(i, j int) bool {
		si, sj := score(p.queues[i]), score(p.queues[j])
		if si != sj {
			return si < sj
		}
		return p.queues[i].idx < p.queues[j].idx
	})
}
