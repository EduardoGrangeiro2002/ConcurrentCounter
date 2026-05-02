package report_analyser

import (
	"testing"
)

func TestAnalyseCountsCodes(t *testing.T) {
	exporter := New()

	exporter.Analyse([]byte("abc\nxyz\nabc"))

	counts := exporter.GetCurrentCounts()

	if counts["abc"] != 2 {
		t.Fatalf("expected abc=2, got %d", counts["abc"])
	}

	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
}
