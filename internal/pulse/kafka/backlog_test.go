package kafka

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"
)

// dispatchBench is a Producer without its goroutines: the test plays the
// coordinator (dispatch with its own clock) and the broker worker (the jobs
// channel), so what dispatch does is exact and independent of the machine.
type dispatchBench struct {
	*Producer
	w    *worker
	now  time.Time
	next uint32
	log  errorLog
}

const benchPartitions = 60 // as many as the two Pulse topics have by default

func newDispatchBench(t *testing.T, secured bool) *dispatchBench {
	t.Helper()
	d := &dispatchBench{now: time.Now()}
	cfg := Config{Bootstrap: []string{"127.0.0.1:1"}, OnError: d.log.handler}
	if secured {
		cfg.SCRAM = testAccount()
	}
	cfg, err := cfg.normalized()
	if err != nil {
		t.Fatal(err)
	}
	d.w = &worker{node: 1, jobs: make(chan *job, cfg.JobQueue)}
	d.Producer = &Producer{cfg: cfg, workers: map[int32]*worker{1: d.w}}
	d.acc.init(cfg.MaxTopics)
	d.setLeaders(1)
	return d
}

func (d *dispatchBench) setLeaders(node int32) {
	d.meta = &cluster{brokers: map[int32]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"}, leaders: map[topicPartition]int32{}, topics: map[string]struct{}{"t": {}}, fetched: d.now}
	for i := range int32(benchPartitions) {
		d.meta.leaders[topicPartition{"t", i}] = node
	}
}

// tick adds one numbered record per partition and dispatches once per
// partition, as the producer does: every new batch wakes the coordinator.
func (d *dispatchBench) tick(t *testing.T) {
	t.Helper()
	for i := range int32(benchPartitions) {
		d.add(t, i)
		d.dispatch(d.now, false)
	}
	d.next++
	d.now = d.now.Add(d.cfg.Linger)
	d.dispatch(d.now, false) // seal, so that every batch holds one record
}

func (d *dispatchBench) add(t *testing.T, partition int32) {
	t.Helper()
	if _, err := d.acc.add(Record{Topic: "t", Partition: partition, Value: binary.BigEndian.AppendUint32(nil, d.next)}, d.now, &d.cfg); err != nil {
		t.Fatal(err)
	}
}

// take empties one worker's queue and returns the record numbers it got per
// partition, in order.
func (d *dispatchBench) take(w *worker, into map[int32][]uint32) int {
	n := 0
	for {
		select {
		case j := <-w.jobs:
			for _, b := range j.batches {
				into[b.tp.partition] = append(into[b.tp.partition], recordNumber(b))
				d.complete(b, nil)
				n++
			}
		default:
			return n
		}
	}
}

// recordNumber reads the value of the only record of b.
func recordNumber(b *batch) uint32 {
	return binary.BigEndian.Uint32(b.records[len(b.records)-5:])
}

func inOrder(t *testing.T, got map[int32][]uint32, from, to uint32) {
	t.Helper()
	for p := range int32(benchPartitions) {
		if uint32(len(got[p])) != to-from {
			t.Fatalf("partition %d got %d records, want %d", p, len(got[p]), to-from)
		}
		for i, n := range got[p] {
			if n != from+uint32(i) {
				t.Fatalf("partition %d record %d is number %d, want %d", p, i, n, from+uint32(i))
			}
		}
	}
}

// While a secured broker refuses logins its worker takes a job per backoff
// step and the backlog grows to DeliveryTimeout. The work of dispatch must
// follow the batches that arrive, not backlog times wake-ups.
func TestBlockedBrokerBacklogIsNotRescanned(t *testing.T) {
	d := newDispatchBench(t, true)
	const ticks = 200 // 4s at the default linger, below DeliveryTimeout
	// Filling the worker queue compares each batch with its job, once.
	fill := uint64(d.cfg.JobQueue * benchPartitions * benchPartitions / 2)
	for i := range uint64(ticks) {
		d.tick(t)
		if batches := (i + 1) * benchPartitions; d.examined > 10*batches+fill {
			t.Fatalf("dispatch examined %d batches for %d", d.examined, batches)
		}
	}
	// The broker is back: everything arrives, each partition in order.
	got := map[int32][]uint32{}
	d.dispatch(d.now, true)
	for d.take(d.w, got) > 0 {
		d.now = d.now.Add(time.Millisecond)
		d.dispatch(d.now, true)
	}
	inOrder(t, got, 0, ticks)
	if r, b := d.acc.pending(); r != 0 || b != 0 || len(d.log.events) != 0 {
		t.Fatalf("pending %d records %d bytes, errors %d", r, b, len(d.log.events))
	}
}

func TestBlockedBrokerBacklogExpires(t *testing.T) {
	d := newDispatchBench(t, true)
	for range 50 {
		d.tick(t)
	}
	d.dispatch(d.now, true)
	queued := map[int32][]uint32{}
	accepted := d.take(d.w, queued) // what the worker queue held is not dispatch's to expire
	for range d.cfg.JobQueue {
		d.w.jobs <- &job{} // still blocked
	}
	d.now = d.now.Add(d.cfg.DeliveryTimeout)
	d.dispatch(d.now, true)
	if want := 50*benchPartitions - accepted; int(d.failed) != want || len(d.log.events) != want || !d.log.has(ErrDeliveryTimeout) {
		t.Fatalf("failed %d, events %d, want %d", d.failed, len(d.log.events), want)
	}
	if r, _ := d.acc.pending(); r != 0 {
		t.Fatalf("%d records pending", r)
	}
}

// New metadata may move the partitions of a blocked broker to a healthy one.
func TestBlockedBrokerBacklogFollowsNewLeader(t *testing.T) {
	d := newDispatchBench(t, true)
	for range 20 {
		d.tick(t)
	}
	other := &worker{node: 2, jobs: make(chan *job, d.cfg.JobQueue)}
	d.workers[2] = other
	got := map[int32][]uint32{}
	d.take(d.w, got) // in flight to the old leader
	for range d.cfg.JobQueue {
		d.w.jobs <- &job{}
	}
	d.setLeaders(2)
	d.dispatch(d.now, true)
	for d.take(other, got) > 0 {
		d.dispatch(d.now, true)
	}
	inOrder(t, got, 0, 20)
}

// A batch too big for the jobs of this round must hold back the later,
// smaller batches of its partition.
func TestBlockedBrokerKeepsOrderAroundLargeBatches(t *testing.T) {
	d := newDispatchBench(t, true)
	d.cfg.MaxRequestBytes = 1500
	add := func(partition int32, n uint32, size int) {
		t.Helper()
		value := make([]byte, size)
		binary.BigEndian.PutUint32(value[size-4:], n)
		if _, err := d.acc.add(Record{Topic: "t", Partition: partition, Value: value}, d.now, &d.cfg); err != nil {
			t.Fatal(err)
		}
		d.acc.requeue(first(d.acc.collect(d.now, 0, true))) // seal
	}
	add(0, 0, 1000)
	add(1, 0, 1000) // does not fit next to partition 0
	add(1, 1, 10)   // would fit there
	got := map[int32][]uint32{}
	d.dispatch(d.now, true)
	for d.take(d.w, got) > 0 {
		d.dispatch(d.now, true)
	}
	if len(got[1]) != 2 || got[1][0] != 0 || got[1][1] != 1 {
		t.Fatalf("partition 1 order %v", got[1])
	}
}

func first(b []*batch, _ time.Time) []*batch { return b }

// Parked batches go out before the new ones collected by the same dispatch.
func TestParkedBatchesGoBeforeNewOnes(t *testing.T) {
	d := newDispatchBench(t, true)
	for range 10 {
		d.tick(t)
	}
	got := map[int32][]uint32{}
	for range 2 {
		if len(d.parked[1]) == 0 {
			t.Fatal("nothing parked")
		}
		d.take(d.w, got) // room again, and new batches before the next dispatch
		for i := range int32(benchPartitions) {
			d.add(t, i)
		}
		d.next++
		d.dispatch(d.now, true)
	}
	for d.take(d.w, got) > 0 {
		d.dispatch(d.now, true)
	}
	inOrder(t, got, 0, d.next)
}

// A graceful Close of a working broker sends what is parked.
func TestShutdownDrainsParkedBatches(t *testing.T) {
	d := newDispatchBench(t, true)
	for range 10 {
		d.tick(t)
	}
	if len(d.parked[1]) == 0 {
		t.Fatal("nothing parked")
	}
	d.forceCtx, d.cfg.RetryBackoff = context.Background(), time.Millisecond
	got := map[int32][]uint32{}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		for j := range d.w.jobs {
			for _, b := range j.batches {
				got[b.tp.partition] = append(got[b.tp.partition], recordNumber(b))
				d.complete(b, nil)
			}
		}
	}()
	d.shutdown()
	if d.abandoned != 0 {
		t.Errorf("abandoned %d", d.abandoned)
	}
	inOrder(t, got, 0, d.next)
}

// Without TLS or SCRAM a full worker queue leaves the batches in the
// accumulator, as before.
func TestPlainBacklogIsNotParked(t *testing.T) {
	d := newDispatchBench(t, false)
	const ticks = 10
	for range ticks {
		d.tick(t)
		if len(d.parked) != 0 {
			t.Fatal("plain batches parked")
		}
	}
	if n, want := len(d.acc.ready), (ticks-d.cfg.JobQueue)*benchPartitions; n != want {
		t.Errorf("%d batches in the accumulator, want %d", n, want)
	}
	got := map[int32][]uint32{}
	for d.take(d.w, got) > 0 {
		d.dispatch(d.now, true)
	}
	inOrder(t, got, 0, ticks)
}

// Close must count what is still held back.
func TestBlockedBrokerBacklogIsAbandonedAtClose(t *testing.T) {
	view := newView()
	b := startSecureBroker(t, view, 1, &secureBroker{account: testAccount(), version: 2})
	view.setLeader("meta", 0, 1)
	cfg := testConfig(view, nil)
	cfg.SCRAM, cfg.JobQueue, cfg.Linger = testAccount(), 1, time.Millisecond
	cfg.RetryBackoff, cfg.MaxRetryBackoff, cfg.DeliveryTimeout = time.Second, 30*time.Second, time.Minute
	p := mustProducer(t, cfg)
	enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
	waitRecords(t, b.fakeBroker, 1)
	b.stop()
	const n = 50
	for range n {
		enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
		time.Sleep(3 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	abandoned, err := p.Close(ctx)
	s := p.Stats()
	if !errors.Is(err, ErrAbandoned) || abandoned < n/2 || s.Pending != 0 || s.PendingBytes != 0 || s.Enqueued != s.SentRecords+s.Failed+uint64(abandoned) {
		t.Fatalf("abandoned %d %v stats %+v", abandoned, err, s)
	}
}
