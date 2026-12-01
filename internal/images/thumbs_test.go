package images

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateDimensionsUsesBoundedConfigurablePixelLimit(t *testing.T) {
	if err := ValidateDimensions(4000, 3000); err != nil {
		t.Fatalf("default boundary rejected: %v", err)
	}
	if err := ValidateDimensions(4001, 3000); err == nil {
		t.Fatal("image above default pixel limit accepted")
	}
	if err := ValidateDimensionsWithLimit(4000, 4000, 16_000_000); err != nil {
		t.Fatalf("configured safe boundary rejected: %v", err)
	}
	if err := ValidateDimensionsWithLimit(1, 1, MaxImagePixels+1); err == nil {
		t.Fatal("configured pixel limit above hard ceiling accepted")
	}
}

func TestCoalesceThumbGenerationRunsOneLeader(t *testing.T) {
	key := t.TempDir() + "/thumb.png"
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	var calls atomic.Int32
	generate := func() error {
		calls.Add(1)
		startOnce.Do(func() { close(started) })
		<-release
		return nil
	}

	firstDone := make(chan error, 1)
	go func() { firstDone <- coalesceThumbGeneration(key, generate) }()
	<-started

	secondDone := make(chan error, 1)
	go func() { secondDone <- coalesceThumbGeneration(key, generate) }()

	deadline := time.Now().Add(time.Second)
	for {
		thumbFlightsMu.Lock()
		flight := thumbFlights[key]
		waiters := 0
		if flight != nil {
			waiters = flight.waiters
		}
		thumbFlightsMu.Unlock()
		if waiters == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second generation did not join the active flight")
		}
		runtime.Gosched()
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("leader failed: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("waiter failed: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("generation calls = %d, want 1", got)
	}
}

func TestWeightedBudgetBlocksCombinedReservations(t *testing.T) {
	budget := newWeightedBudget(10)
	releaseFirst := budget.acquire(7)
	attempting := make(chan struct{})
	acquired := make(chan struct{})
	go func() {
		close(attempting)
		releaseSecond := budget.acquire(4)
		close(acquired)
		releaseSecond()
	}()
	<-attempting

	select {
	case <-acquired:
		t.Fatal("combined reservations exceeded budget capacity")
	case <-time.After(10 * time.Millisecond):
	}
	releaseFirst()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("waiting reservation was not admitted after release")
	}
}
