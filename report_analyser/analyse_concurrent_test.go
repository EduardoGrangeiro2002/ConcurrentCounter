package report_analyser

import (
	"sync"
	"testing"
)

func TestAnalyseConcurrent(t *testing.T) {
	exporter := New()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for j := 0; j < 1000; j++ {
				exporter.Analyse([]byte("AU_ieu13\n103956\nghgqb\n10002\na012ne"))
			}
		}()
	}

	wg.Wait()

	counts := exporter.GetCurrentCounts()

	if counts["AU_ieu13"] != 1e5 {
		t.Fatalf("expected AU_ieu13=100,000, got %d", counts["AU_ieu13"])
	}
}
