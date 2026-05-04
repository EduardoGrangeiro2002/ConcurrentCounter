package report_analyser

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"io"
	"sync"
	"time"
)

const (
	defaultShardCount = 256
	maxCodeLength     = 256
)

type DataExporter interface {
	Analyse(content []byte)

	GetCurrentCounts() map[string]uint64

	Subscribe(writer io.WriteCloser, interval time.Duration) error

	Shutdown(ctx context.Context) error
}

type IntervalJob struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func RunEvery(
	parentCtx context.Context,
	interval time.Duration,
	fn func(ctx context.Context) error,
) (*IntervalJob, error) {
	if interval <= 0 {
		return nil, errors.New("Interval must be greater than 0")
	}

	ctx, cancel := context.WithCancel(parentCtx)

	job := &IntervalJob{
		cancel: cancel,
		done:   make(chan struct{}),
	}

	go func() {
		defer close(job.done)

		ticker := time.NewTicker(interval)

		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				err := fn(ctx)
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return job, nil
}

func (j *IntervalJob) Stop(ctx context.Context) error {
	j.once.Do(func() {
		j.cancel()
	})

	select {
	case <-j.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type entry struct {
	code  []byte
	count uint64
}

type shard struct {
	mu     sync.Mutex
	report map[uint64][]entry
}

type Exporter struct {
	ctx    context.Context
	cancel context.CancelFunc

	shards []shard

	closed bool

	subscribersMu sync.Mutex
	subscribers   []*subscriber
}

var _ DataExporter = (*Exporter)(nil)

type subscriber struct {
	writer io.WriteCloser
	once   sync.Once
	job    *IntervalJob
}

func hashBytes(code []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(code)
	return h.Sum64()
}

func isValidCode(code []byte) bool {
	return len(code) > 0 && len(code) <= maxCodeLength
}

func (e *Exporter) incrementer(code []byte) {
	hash := hashBytes(code)

	shard := &e.shards[hash&uint64(defaultShardCount-1)]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	entries := shard.report[hash]

	for i := range entries {
		if bytes.Equal(entries[i].code, code) {
			entries[i].count++
			shard.report[hash] = entries
			return
		}
	}

	savedCode := append([]byte(nil), code...)

	entries = append(entries, entry{
		code:  savedCode,
		count: 1,
	})

	shard.report[hash] = entries
}

func (e *Exporter) Analyse(content []byte) {
	if len(content) == 0 {
		return
	}

	start := 0

	for i, b := range content {
		if b != '\n' {
			continue
		}

		if isValidCode(content[start:i]) {
			e.incrementer(content[start:i])
		}
		start = i + 1
	}

	if isValidCode(content[start:]) {
		e.incrementer(content[start:])
	}
}

func (e *Exporter) GetCurrentCounts() map[string]uint64 {
	snapshot := make(map[string]uint64)

	for i := range e.shards {
		e.shards[i].mu.Lock()
		for _, entries := range e.shards[i].report {
			for _, entry := range entries {
				snapshot[string(entry.code)] = entry.count
			}
		}
		e.shards[i].mu.Unlock()
	}

	return snapshot
}

func (e *Exporter) Subscribe(writer io.WriteCloser, interval time.Duration) error {
	if writer == nil {
		return errors.New("writer is nil")
	}

	e.subscribersMu.Lock()
	defer e.subscribersMu.Unlock()

	if e.closed {
		return errors.New("Exporter is closed")
	}

	job, err := RunEvery(e.ctx, interval, func(ctx context.Context) error {
		counts := e.GetCurrentCounts()

		data, err := json.Marshal(counts)

		if err != nil {
			return err
		}

		data = append(data, '\n')

		_, err = writer.Write(data)
		return err
	})

	if err != nil {
		return err
	}

	e.subscribers = append(e.subscribers, &subscriber{job: job, writer: writer})

	return nil
}

func (e *Exporter) Shutdown(ctx context.Context) error {
	e.subscribersMu.Lock()
	if e.closed {
		e.subscribersMu.Unlock()
		return nil
	}

	e.closed = true
	e.cancel()

	subscribers := append([]*subscriber(nil), e.subscribers...)
	e.subscribers = nil
	e.subscribersMu.Unlock()

	var firstErr error

	for _, subscriber := range subscribers {
		subscriber.once.Do(func() {
			if err := subscriber.job.Stop(ctx); err != nil && firstErr == nil {
				firstErr = err
			}

			if err := subscriber.writer.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		})
	}
	return firstErr
}

func New() *Exporter {
	ctx, cancel := context.WithCancel(context.Background())
	shards := make([]shard, defaultShardCount)

	for i := range shards {
		shards[i].report = make(map[uint64][]entry)
	}

	return &Exporter{
		shards: shards,
		ctx:    ctx,
		cancel: cancel,
	}
}
