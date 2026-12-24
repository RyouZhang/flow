package output

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/RyouZhang/flow/v2"
)

type item struct {
	ID   string
	Tags []string
}

func cloneItem(m *flow.Message) (*flow.Message, error) {
	p := m.Data().(*item)
	tags := make([]string, len(p.Tags))
	copy(tags, p.Tags)
	return m.Clone().SetData(&item{ID: p.ID, Tags: tags}), nil
}

func TestForkZeroCopyAndPerSubscriberDeepCopy(t *testing.T) {
	ctx := context.Background()

	// 1. Single subscriber without WithDeepCopy: zero copy.
	f1 := NewFork(1)
	ch1 := f1.Subscribe()
	orig := flow.NewMessage(ctx).SetData(&item{ID: "one", Tags: []string{"x"}})
	if err := f1.Emit(orig); err != nil {
		t.Fatal(err)
	}
	f1.Close()

	got := <-ch1
	if got != orig {
		t.Fatal("expected zero-copy original pointer")
	}
	if _, ok := <-ch1; ok {
		t.Fatal("expected downstream channel closed after Close()")
	}

	// 2. Mixed subscribers: read-only (zero-copy) + mutator (WithDeepCopy).
	var mixedClones atomic.Int32
	fMixed := NewFork(4)
	chReadOnly := fMixed.Subscribe()
	chMutator := fMixed.Subscribe(flow.WithDeepCopy(func(m *flow.Message) (*flow.Message, error) {
		mixedClones.Add(1)
		return cloneItem(m)
	}))

	mMixed := flow.NewMessage(ctx).SetData(&item{ID: "mix", Tags: []string{"orig"}})
	if err := fMixed.Emit(mMixed); err != nil {
		t.Fatal(err)
	}
	fMixed.Close()

	gotMut := <-chMutator
	gotMut.Data().(*item).Tags[0] = "mutated"
	gotRO := <-chReadOnly
	if gotRO != mMixed || gotRO.Data().(*item).Tags[0] != "orig" {
		t.Fatalf("read-only subscriber got mutated or wrong pointer: %+v", gotRO.Data())
	}
	if mixedClones.Load() != 1 {
		t.Fatalf("mixedClones = %d, want 1", mixedClones.Load())
	}

	// 3. Two DeepCopy subscribers + one zero-copy subscriber: 2 clones per msg (8 total).
	var allClones atomic.Int32
	cloneFn := flow.WithDeepCopy(func(m *flow.Message) (*flow.Message, error) {
		allClones.Add(1)
		return cloneItem(m)
	})
	fAll := NewFork(8)
	chA := fAll.Subscribe(cloneFn)
	chB := fAll.Subscribe(cloneFn)
	chC := fAll.Subscribe()

	var wg sync.WaitGroup
	check := func(tag string, ch <-chan *flow.Message) {
		defer wg.Done()
		for m := range ch {
			m.Set("b", tag)
			p := m.Data().(*item)
			p.Tags[0] = tag
			if v, _ := m.Get("b"); v != tag || p.Tags[0] != tag {
				t.Errorf("branch %s mutated", tag)
			}
		}
	}
	wg.Add(3)
	go check("A", chA)
	go check("B", chB)
	go check("C", chC)

	for range 4 {
		if err := fAll.Emit(flow.NewMessage(ctx).SetData(&item{ID: "m", Tags: []string{"init"}})); err != nil {
			t.Fatal(err)
		}
	}
	fAll.Close()
	wg.Wait()

	if allClones.Load() != 8 {
		t.Fatalf("allClones = %d, want 8", allClones.Load())
	}

	// 4. Independent per-subscriber filtering: unfiltered receives all, filtered receives only matches.
	fFilter := NewFork(8)
	chAll := fFilter.Subscribe()
	chVIP := fFilter.Subscribe(flow.WithFilter(func(m *flow.Message) bool {
		v, ok := flow.Data[int](m)
		return ok && v >= 10
	}))
	for _, v := range []int{1, 10, 20, 3} {
		if err := fFilter.Emit(flow.NewMessage(ctx).SetData(v)); err != nil {
			t.Fatal(err)
		}
	}
	fFilter.Close()

	allCount, vipCount := 0, 0
	for range chAll {
		allCount++
	}
	for range chVIP {
		vipCount++
	}
	if allCount != 4 || vipCount != 2 {
		t.Fatalf("allCount=%d vipCount=%d, want 4, 2", allCount, vipCount)
	}
}

func TestRouterFirstMatchDefaultAndDrop(t *testing.T) {
	ctx := context.Background()
	r := NewRouter(8)

	chEven := r.Subscribe(flow.WithFilter(func(m *flow.Message) bool {
		v := m.Data().(int)
		if v < 0 {
			panic("filter-boom")
		}
		return v%2 == 0
	}))
	chLarge := r.Subscribe(flow.WithFilter(
		func(m *flow.Message) bool { v, ok := flow.Data[int](m); return ok && v >= 10 },
		func(m *flow.Message) bool { v, ok := flow.Data[int](m); return ok && v < 100 },
	))
	// Unfiltered route subscribed last acts as default branch.
	chDef := r.Subscribe()

	var errCount int
	// -1: panic in even, false in large -> default (1 err)
	//  2: even (first match)
	// 10: even (first match — does NOT duplicate into large!)
	// 11: large (first match)
	// 101: fails < 100 -> default
	//  3: neither -> default
	for _, v := range []int{-1, 2, 10, 11, 101, 3} {
		if err := r.Emit(flow.NewMessage(ctx).SetData(v)); err != nil {
			errCount++
		}
	}
	r.Close()

	if errCount != 1 {
		t.Fatalf("errCount = %d, want 1", errCount)
	}

	drain := func(ch <-chan *flow.Message) (n int) {
		for range ch {
			n++
		}
		return n
	}
	if e, l, def := drain(chEven), drain(chLarge), drain(chDef); e != 2 || l != 1 || def != 3 {
		t.Fatalf("even=%d large=%d def=%d, want 2, 1, 3", e, l, def)
	}

	// Without a default route, unmatched messages are cleanly dropped.
	rDrop := NewRouter(4)
	chPos := rDrop.Subscribe(flow.WithFilter(func(m *flow.Message) bool {
		v, ok := flow.Data[int](m)
		return ok && v > 0
	}))
	if err := rDrop.Emit(flow.NewMessage(ctx).SetData(-5)); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if err := rDrop.Emit(flow.NewMessage(ctx).SetData(5)); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	rDrop.Close()
	if drain(chPos) != 1 {
		t.Fatal("expected unmatched message to be dropped")
	}

	// Clone error propagation on matched route.
	wantErr := errors.New("copy-err")
	r2 := NewRouter(4)
	chErr := r2.Subscribe(flow.WithDeepCopy(func(m *flow.Message) (*flow.Message, error) {
		return nil, wantErr
	}))
	if err := r2.Emit(flow.NewMessage(ctx).SetData(1)); !errors.Is(err, wantErr) {
		t.Fatalf("Emit = %v, want %v", err, wantErr)
	}
	r2.Close()
	if drain(chErr) != 0 {
		t.Fatal("expected 0 messages on clone error")
	}
}
