package flow

import (
	"sync"
)

type MergeBrick struct {
	name string
	lc   ILifeCycle

	mu        sync.Mutex
	managed   bool
	started   bool
	inQueues  []<-chan *Message
	startOnce sync.Once
	wg        sync.WaitGroup
	outQueue  chan *Message
}

func (b *MergeBrick) Name() string {
	return b.name
}

func (b *MergeBrick) AddLifeCycle(lc ILifeCycle) {
	b.lc = lc
}

func (b *MergeBrick) setManaged() {
	b.mu.Lock()
	b.managed = true
	b.mu.Unlock()
}

func (b *MergeBrick) start() {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return
	}
	b.started = true
	queues := b.inQueues
	b.inQueues = nil
	b.wg.Add(len(queues))
	b.mu.Unlock()

	for _, q := range queues {
		q := q
		go func() {
			defer b.wg.Done()
			for msg := range q {
				b.outQueue <- msg
			}
		}()
	}
	b.startOnce.Do(func() {
		go func() {
			b.wg.Wait()
			close(b.outQueue)
			if b.lc != nil {
				b.lc.Done()
			}
		}()
	})
}

func (b *MergeBrick) Output() <-chan *Message {
	return b.outQueue
}

func (b *MergeBrick) Linked(inQueue <-chan *Message) {
	b.mu.Lock()
	if b.managed && !b.started {
		b.inQueues = append(b.inQueues, inQueue)
		b.mu.Unlock()
		return
	}
	b.wg.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.wg.Done()
		for msg := range inQueue {
			b.outQueue <- msg
		}
	}()
	b.startOnce.Do(func() {
		go func() {
			b.wg.Wait()
			close(b.outQueue)
			if b.lc != nil {
				b.lc.Done()
			}
		}()
	})
}

func NewMergeBrick(name string, chanSize int) *MergeBrick {
	return &MergeBrick{
		name:     name,
		outQueue: make(chan *Message, chanSize)}
}
