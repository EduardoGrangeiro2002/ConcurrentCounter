package report_analyser

import (
	"sync"
	"testing"
)

func TestGetCurrentCountsDoesNotReset(t *testing.T) {
	exporter := New()

	exporter.Analyse([]byte("abc\nxyz\nabc"))

	first := exporter.GetCurrentCounts()
	second := exporter.GetCurrentCounts()

	if first["abc"] != 2 || second["abc"] != 2 {
		t.Fatalf("expected abc to remain 2, got first=%d second=%d", first["abc"], second["abc"])
	}
	if first["xyz"] != 1 || second["xyz"] != 1 {
		t.Fatalf("expected xyz to remain 1, got first=%d second=%d", first["xyz"], second["xyz"])
	}
}

func TestGetCurrentCountsReturnsSnapshot(t *testing.T) {
	exporter := New()

	exporter.Analyse([]byte("abc\nxyz"))

	counts := exporter.GetCurrentCounts()
	counts["abc"] = 999
	counts["new"] = 100

	next := exporter.GetCurrentCounts()
	if next["abc"] != 1 {
		t.Fatalf("expected internal abc count to remain 1, got %d", next["abc"])
	}
	if _, ok := next["new"]; ok {
		t.Fatal("expected external map mutation not to affect internal state")
	}
}

func TestGetCurrentCountsConcurrentWithAnalyse(t *testing.T) {
	exporter := New()

	var writers sync.WaitGroup
	done := make(chan struct{})

	var readers sync.WaitGroup
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
					_ = exporter.GetCurrentCounts()
				}
			}
		}()
	}

	for i := 0; i < 100; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for j := 0; j < 1000; j++ {
				exporter.Analyse([]byte("abc\nxyz"))
			}
		}()
	}

	writers.Wait()
	close(done)
	readers.Wait()

	counts := exporter.GetCurrentCounts()
	if counts["abc"] != 100000 {
		t.Fatalf("expected abc=100000, got %d", counts["abc"])
	}
	if counts["xyz"] != 100000 {
		t.Fatalf("expected xyz=100000, got %d", counts["xyz"])
	}
}
