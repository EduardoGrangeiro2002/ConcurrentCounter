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
	closed     bool
	writeErr   error
	closeErr   error
	attemptsCh chan struct{}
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

func TestSubscribeAfterShutdown(t *testing.T) {
	exporter := New()
	shutdownExporter(t, exporter)

	writer := newRecordingWriteCloser()
	if err := exporter.Subscribe(writer, time.Second); err == nil {
		t.Fatal("expected Subscribe after Shutdown to return error")
	}
}
