package godisruptor

import (
	"fmt"
	"testing"
	"time"
)

type testEvent struct {
	Value int64
}

func publishValues(ring *RingBuffer[testEvent], total int64) {
	for value := range total {
		ring.PublishEvent(func(event *testEvent) {
			event.Value = value
		})
	}
}

func readValues(
	ring *RingBuffer[testEvent],
	barrier *SequenceBarrier,
	consumer *Sequence,
	total int64,
) error {
	for next := int64(0); next < total; {
		available, err := barrier.WaitFor(next)
		if err != nil {
			return fmt.Errorf(
				"WaitFor(%d) failed after %d events: %w",
				next,
				next,
				err,
			)
		}

		for sequence := next; sequence <= available; sequence++ {
			got := ring.Get(sequence).Value

			if got != sequence {
				return fmt.Errorf(
					"event %d holds value %d, want %d",
					sequence,
					got,
					sequence,
				)
			}
		}

		consumer.Store(available)
		next = available + 1
	}

	return nil
}

func consumeValues(
	t *testing.T,
	ring *RingBuffer[testEvent],
	barrier *SequenceBarrier,
	consumer *Sequence,
	total int64,
) {
	t.Helper()

	err := readValues(ring, barrier, consumer, total)
	if err != nil {
		t.Fatal(err)
	}
}

func startReader(
	ring *RingBuffer[testEvent],
	barrier *SequenceBarrier,
	consumer *Sequence,
	total int64,
) <-chan error {
	done := make(chan error, 1)

	go func() {
		done <- readValues(ring, barrier, consumer, total)
	}()

	return done
}

func awaitReader(t *testing.T, done <-chan error) {
	t.Helper()

	err := <-done
	if err != nil {
		t.Error(err)
	}
}

func TestRingBufferDeliversEveryEventInOrder(t *testing.T) {
	const total = 10000

	forEachWaitStrategy(t, func(t *testing.T, strategy WaitStrategy) {
		skipBusySpinOnFewCores(t, strategy)
		sequencer := NewSequencer(testBufferSize, strategy)
		ring := NewRingBuffer[testEvent](sequencer)
		consumer := NewSequence(InitialSequence)
		sequencer.AddConsumerSequences(consumer)
		barrier := sequencer.NewBarrier()
		watchdog := time.AfterFunc(30*time.Second, barrier.Alert)
		defer watchdog.Stop()

		go publishValues(ring, total)

		consumeValues(
			t,
			ring,
			barrier,
			consumer,
			total,
		)
	})
}

func TestRingBufferDeliversEveryEventToEveryConsumer(t *testing.T) {
	const total = 10000

	forEachWaitStrategy(t, func(t *testing.T, strategy WaitStrategy) {
		skipBusySpinOnFewCores(t, strategy)
		sequencer := NewSequencer(testBufferSize, strategy)
		ring := NewRingBuffer[testEvent](sequencer)
		first := NewSequence(InitialSequence)
		second := NewSequence(InitialSequence)
		sequencer.AddConsumerSequences(first, second)
		firstBarrier := sequencer.NewBarrier()
		secondBarrier := sequencer.NewBarrier()
		firstWatchdog := time.AfterFunc(30*time.Second, firstBarrier.Alert)
		defer firstWatchdog.Stop()
		secondWatchdog := time.AfterFunc(30*time.Second, secondBarrier.Alert)
		defer secondWatchdog.Stop()

		go publishValues(ring, total)

		firstDone := startReader(ring, firstBarrier, first, total)
		secondDone := startReader(ring, secondBarrier, second, total)

		awaitReader(t, firstDone)
		awaitReader(t, secondDone)
	})
}

func TestRingBufferDeliversEveryEventToChainedConsumers(t *testing.T) {
	const total = 10000

	forEachWaitStrategy(t, func(t *testing.T, strategy WaitStrategy) {
		skipBusySpinOnFewCores(t, strategy)
		sequencer := NewSequencer(testBufferSize, strategy)
		ring := NewRingBuffer[testEvent](sequencer)
		first := NewSequence(InitialSequence)
		second := NewSequence(InitialSequence)
		sequencer.AddConsumerSequences(first, second)
		firstBarrier := sequencer.NewBarrier()
		secondBarrier := sequencer.NewBarrier(first)
		firstWatchdog := time.AfterFunc(30*time.Second, firstBarrier.Alert)
		defer firstWatchdog.Stop()
		secondWatchdog := time.AfterFunc(30*time.Second, secondBarrier.Alert)
		defer secondWatchdog.Stop()

		go publishValues(ring, total)

		firstDone := startReader(ring, firstBarrier, first, total)
		secondDone := startReader(ring, secondBarrier, second, total)

		awaitReader(t, firstDone)
		awaitReader(t, secondDone)
	})
}

func TestRingBufferPublishEventMakesTheEventVisible(t *testing.T) {
	sequencer := newTestSequencer()
	ring := NewRingBuffer[testEvent](sequencer)
	barrier := sequencer.NewBarrier()

	ring.PublishEvent(func(event *testEvent) {
		event.Value = 42
	})

	available, err := barrier.WaitFor(0)
	if err != nil {
		t.Fatalf("WaitFor(0) error = %v, want nil", err)
	}

	if available != 0 {
		t.Fatalf("WaitFor(0) = %d, want 0", available)
	}

	if got := ring.Get(0).Value; got != 42 {
		t.Fatalf("event 0 holds value %d, want 42", got)
	}
}

func TestRingBufferPublishEventPublishesWhenWriteFails(t *testing.T) {
	sequencer := newTestSequencer()
	ring := NewRingBuffer[testEvent](sequencer)
	barrier := sequencer.NewBarrier()
	watchdog := time.AfterFunc(time.Second, barrier.Alert)
	defer watchdog.Stop()

	assertPanics(t, func() {
		ring.PublishEvent(func(event *testEvent) {
			panic("write failed")
		})
	})

	_, err := barrier.WaitFor(0)

	if err != nil {
		t.Fatalf(
			"WaitFor(0) error = %v, want the abandoned event to be published",
			err,
		)
	}
}
