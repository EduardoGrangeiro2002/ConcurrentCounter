package report_analyser

import (
	"bytes"
	"testing"
)

func TestAnalyseWithoutTrailingNewline(t *testing.T) {
	exporter := New()

	exporter.Analyse([]byte("abc\nxyz"))

	counts := exporter.GetCurrentCounts()
	if counts["abc"] != 1 {
		t.Fatalf("expected abc=1, got %d", counts["abc"])
	}
	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
}

func TestAnalyseEmptyInput(t *testing.T) {
	exporter := New()

	exporter.Analyse(nil)
	exporter.Analyse([]byte{})

	counts := exporter.GetCurrentCounts()
	if len(counts) != 0 {
		t.Fatalf("expected empty counts, got %v", counts)
	}
}

func TestAnalyseIgnoresEmptyLines(t *testing.T) {
	exporter := New()

	exporter.Analyse([]byte("abc\n\nxyz\n"))

	counts := exporter.GetCurrentCounts()
	if counts["abc"] != 1 {
		t.Fatalf("expected abc=1, got %d", counts["abc"])
	}
	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
	if _, ok := counts[""]; ok {
		t.Fatal("expected empty lines to be ignored")
	}
}

func TestAnalyseCorruptedInput(t *testing.T) {
	exporter := New()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Analyse panicked with corrupted input: %v", r)
		}
	}()

	exporter.Analyse([]byte("abc\n\x00bad\nxyz"))

	counts := exporter.GetCurrentCounts()
	if counts["abc"] != 1 {
		t.Fatalf("expected abc=1, got %d", counts["abc"])
	}
	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
}

func TestAnalyseSkipsCodesLongerThanMaxLength(t *testing.T) {
	exporter := New()

	validMaxCode := bytes.Repeat([]byte("b"), maxCodeLength)
	tooLongCode := bytes.Repeat([]byte("a"), maxCodeLength+1)

	content := []byte("abc\n")
	content = append(content, validMaxCode...)
	content = append(content, '\n')
	content = append(content, tooLongCode...)
	content = append(content, []byte("\nxyz")...)

	exporter.Analyse(content)

	counts := exporter.GetCurrentCounts()
	if counts["abc"] != 1 {
		t.Fatalf("expected abc=1, got %d", counts["abc"])
	}
	if counts[string(validMaxCode)] != 1 {
		t.Fatalf("expected max length code to be counted, got %d", counts[string(validMaxCode)])
	}
	if _, ok := counts[string(tooLongCode)]; ok {
		t.Fatal("expected code longer than max length to be skipped")
	}
	if counts["xyz"] != 1 {
		t.Fatalf("expected xyz=1, got %d", counts["xyz"])
	}
}
