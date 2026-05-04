package report_analyser

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

var errTestWriterClosed = errors.New("writer is closed")

type recordingWriteCloser struct {
	mu         sync.Mutex
	writes     [][]byte
	attempts   int
	closes     int
	closed     bool
	writeErr   error
	closeErr   error
	attemptsCh chan struct{}
}

type blockingWriteCloser struct {
	started chan struct{}
	release chan struct{}

	once sync.Once
}

func newBlockingWriteCloser() *blockingWriteCloser {
	return &blockingWriteCloser{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (w *blockingWriteCloser) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.started)
	})

	<-w.release

	return len(p), nil
}

func (w *blockingWriteCloser) Close() error {
	w.once.Do(func() {
		close(w.started)
	})

	return nil
}

func (w *blockingWriteCloser) releaseWrite() {
	close(w.release)
}

func newRecordingWriteCloser() *recordingWriteCloser {
	return &recordingWriteCloser{
		attemptsCh: make(chan struct{}, 64),
	}
}

func (w *recordingWriteCloser) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.attempts++
	select {
	case w.attemptsCh <- struct{}{}:
	default:
	}

	if w.closed {
		return 0, errTestWriterClosed
	}
	if w.writeErr != nil {
		return 0, w.writeErr
	}

	cp := append([]byte(nil), p...)
	w.writes = append(w.writes, cp)

	return len(p), nil
}

func (w *recordingWriteCloser) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closes++
	w.closed = true
	return w.closeErr
}

func (w *recordingWriteCloser) writeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return len(w.writes)
}

func (w *recordingWriteCloser) attemptCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.attempts
}

func (w *recordingWriteCloser) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.closed
}

func (w *recordingWriteCloser) closeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.closes
}

func (w *recordingWriteCloser) lastWrite() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.writes) == 0 {
		return nil
	}

	cp := append([]byte(nil), w.writes[len(w.writes)-1]...)
	return cp
}

func waitForWriteAttempt(t *testing.T, w *recordingWriteCloser) {
	t.Helper()

	select {
	case <-w.attemptsCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for subscriber write")
	}
}

func shutdownExporter(t *testing.T, exporter *Exporter) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown returned error: %v", err)
	}
}

func TestSubscribeWritesReports(t *testing.T) {
	exporter := New()
	defer shutdownExporter(t, exporter)

	exporter.Analyse([]byte("abc\nxyz\nabc"))

	writer := newRecordingWriteCloser()
	if err := exporter.Subscribe(writer, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	waitForWriteAttempt(t, writer)

	var counts map[string]uint64
	if err := json.Unmarshal(writer.lastWrite(), &counts); err != nil {
		t.Fatalf("expected JSON report, got error: %v", err)
	}
	if counts["abc"] != 2 {
		t.Fatalf("expected abc=2, got %d", counts["abc"])
	}
	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
}

func TestSubscribeMultipleIntervals(t *testing.T) {
	exporter := New()
	defer shutdownExporter(t, exporter)

	exporter.Analyse([]byte("abc\nxyz"))

	writers := []*recordingWriteCloser{
		newRecordingWriteCloser(),
		newRecordingWriteCloser(),
		newRecordingWriteCloser(),
	}
	intervals := []time.Duration{
		5 * time.Millisecond,
		10 * time.Millisecond,
		15 * time.Millisecond,
	}

	for i, writer := range writers {
		if err := exporter.Subscribe(writer, intervals[i]); err != nil {
			t.Fatalf("Subscribe %d returned error: %v", i, err)
		}
	}

	for i, writer := range writers {
		waitForWriteAttempt(t, writer)
		if writer.writeCount() == 0 {
			t.Fatalf("expected writer %d to receive at least one report", i)
		}
	}
}

func TestSubscriberWriterError(t *testing.T) {
	exporter := New()
	defer shutdownExporter(t, exporter)

	writeErr := errors.New("write failed")
	writer := newRecordingWriteCloser()
	writer.writeErr = writeErr

	if err := exporter.Subscribe(writer, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	waitForWriteAttempt(t, writer)

	if writer.attemptCount() == 0 {
		t.Fatal("expected writer to be attempted")
	}

	attemptsAfterError := writer.attemptCount()
	time.Sleep(30 * time.Millisecond)
	if writer.attemptCount() != attemptsAfterError {
		t.Fatal("expected subscriber job to stop after writer error")
	}
}

func TestSlowSubscriberDoesNotBlockOtherSubscribers(t *testing.T) {
	exporter := New()
	defer shutdownExporter(t, exporter)

	exporter.Analyse([]byte("abc\nxyz"))

	slowWriter := newBlockingWriteCloser()
	fastWriter := newRecordingWriteCloser()

	if err := exporter.Subscribe(slowWriter, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe slow writer returned error: %v", err)
	}
	if err := exporter.Subscribe(fastWriter, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe fast writer returned error: %v", err)
	}

	select {
	case <-slowWriter.started:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for slow subscriber to start writing")
	}

	waitForWriteAttempt(t, fastWriter)

	if fastWriter.writeCount() == 0 {
		t.Fatal("expected fast subscriber to receive a report while slow subscriber is blocked")
	}

	slowWriter.releaseWrite()
}

func TestSubscribeInvalidIntervals(t *testing.T) {
	exporter := New()
	defer shutdownExporter(t, exporter)

	if err := exporter.Subscribe(newRecordingWriteCloser(), 0); err == nil {
		t.Fatal("expected Subscribe with zero interval to return error")
	}

	if err := exporter.Subscribe(newRecordingWriteCloser(), -time.Second); err == nil {
		t.Fatal("expected Subscribe with negative interval to return error")
	}
}

func TestShutdownStopsSubscribers(t *testing.T) {
	exporter := New()

	writer := newRecordingWriteCloser()
	if err := exporter.Subscribe(writer, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	waitForWriteAttempt(t, writer)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown returned error: %v", err)
	}

	if !writer.isClosed() {
		t.Fatal("expected writer to be closed after shutdown")
	}

	writesAfterShutdown := writer.writeCount()
	time.Sleep(30 * time.Millisecond)
	if writer.writeCount() != writesAfterShutdown {
		t.Fatal("expected no writes after shutdown completed")
	}
}

func TestShutdownCanBeCalledMultipleTimes(t *testing.T) {
	exporter := New()

	writer := newRecordingWriteCloser()
	if err := exporter.Subscribe(writer, 5*time.Millisecond); err != nil {
		t.Fatalf("Subscribe returned error: %v", err)
	}

	waitForWriteAttempt(t, writer)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown returned error: %v", err)
	}
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown returned error: %v", err)
	}

	if writer.closeCount() != 1 {
		t.Fatalf("expected writer to be closed once, got %d", writer.closeCount())
	}
}

func TestSubscribeAfterShutdown(t *testing.T) {
	exporter := New()
	shutdownExporter(t, exporter)

	writer := newRecordingWriteCloser()
	if err := exporter.Subscribe(writer, time.Second); err == nil {
		t.Fatal("expected Subscribe after Shutdown to return error")
	}
}

func TestSubscribeConcurrentWithShutdown(t *testing.T) {
	exporter := New()

	start := make(chan struct{})

	var wg sync.WaitGroup
	var successMu sync.Mutex
	successfulWriters := make([]*recordingWriteCloser, 0, 64)

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			<-start

			writer := newRecordingWriteCloser()
			err := exporter.Subscribe(writer, 50*time.Millisecond)
			if err != nil {
				return
			}

			successMu.Lock()
			successfulWriters = append(successfulWriters, writer)
			successMu.Unlock()
		}()
	}

	shutdownDone := make(chan error, 1)
	close(start)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		shutdownDone <- exporter.Shutdown(ctx)
	}()

	wg.Wait()

	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown returned error: %v", err)
	}

	successMu.Lock()
	defer successMu.Unlock()

	for i, writer := range successfulWriters {
		if writer.closeCount() != 1 {
			t.Fatalf("expected successful writer %d to be closed once, got %d", i, writer.closeCount())
		}
	}

	if err := exporter.Subscribe(newRecordingWriteCloser(), time.Second); err == nil {
		t.Fatal("expected Subscribe after concurrent Shutdown to return error")
	}
}
