package report_analyser

import (
	"encoding/json"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

type discardWriteCloser struct{}

func (discardWriteCloser) Write(p []byte) (int, error) {
	return len(p), nil
}

func (discardWriteCloser) Close() error {
	return nil
}

func seedUniqueCodes(exporter *Exporter, count int) {
	var buf [64]byte

	for i := 0; i < count; i++ {
		n := copy(buf[:], "code_")
		content := strconv.AppendInt(buf[:n], int64(i), 10)
		exporter.Analyse(content)
	}
}

func BenchmarkAnalyseSingleCode(b *testing.B) {
	exporter := New()
	content := []byte("abc")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		exporter.Analyse(content)
	}
}

func BenchmarkAnalyseMultipleCodes(b *testing.B) {
	exporter := New()
	content := []byte("abc\nxyz\n123\n456\n789")

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		exporter.Analyse(content)
	}
}

func BenchmarkAnalyseParallel(b *testing.B) {
	exporter := New()
	content := []byte("abc\nxyz\n123\n456\n789")

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			exporter.Analyse(content)
		}
	})
}

func BenchmarkAnalyse100Goroutines(b *testing.B) {
	const goroutines = 100

	exporter := New()
	content := []byte("abc\nxyz\n123\n456\n789")

	exporter.Analyse(content)

	var ops uint64
	var wg sync.WaitGroup

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for {
				next := int(atomic.AddUint64(&ops, 1))
				if next > b.N {
					return
				}

				exporter.Analyse(content)
			}
		}()
	}

	wg.Wait()
}

func BenchmarkAnalyseKnownCodes(b *testing.B) {
	exporter := New()
	content := []byte("abc\nxyz\n123\n456\n789")

	exporter.Analyse(content)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		exporter.Analyse(content)
	}
}

func BenchmarkAnalyseNewCodes(b *testing.B) {
	exporter := New()
	var buf [64]byte

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		n := copy(buf[:], "code_")
		content := strconv.AppendInt(buf[:n], int64(i), 10)
		exporter.Analyse(content)
	}
}

func BenchmarkGetCurrentCounts(b *testing.B) {
	exporter := New()
	exporter.Analyse([]byte("abc\nxyz\n123\n456\n789"))

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_ = exporter.GetCurrentCounts()
	}
}

func BenchmarkGetCurrentCountsLargeMap(b *testing.B) {
	exporter := New()
	seedUniqueCodes(exporter, 10000)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_ = exporter.GetCurrentCounts()
	}
}

func BenchmarkReportToSubscriber(b *testing.B) {
	exporter := New()
	writer := discardWriteCloser{}

	seedUniqueCodes(exporter, 100)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		counts := exporter.GetCurrentCounts()

		data, err := json.Marshal(counts)
		if err != nil {
			b.Fatal(err)
		}

		data = append(data, '\n')

		if _, err := writer.Write(data); err != nil {
			b.Fatal(err)
		}
	}
}
