package storage

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

type Storage interface {
	Store(metric metrics.Metric) error
	StoreBatch(metrics []metrics.Metric) error
	Query(req metrics.QueryRequest) ([]metrics.AggregatedMetric, error)
	Close() error
}

type BadgerStorage struct {
	db     *badger.DB
	logger *zap.Logger
	buffer *MemoryBuffer
	config StorageConfig
	mu     sync.RWMutex
}

type StorageConfig struct {
	DataDir         string
	BufferSize      int
	FlushInterval   time.Duration
	RetentionPeriod time.Duration
}

type MemoryBuffer struct {
	metrics []metrics.Metric
	mu      sync.RWMutex
	maxSize int
}

func NewMemoryBuffer(maxSize int) *MemoryBuffer {
	return &MemoryBuffer{
		metrics: make([]metrics.Metric, 0, maxSize),
		maxSize: maxSize,
	}
}

func (mb *MemoryBuffer) Add(metric metrics.Metric) bool {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	
	if len(mb.metrics) >= mb.maxSize {
		return false
	}
	
	mb.metrics = append(mb.metrics, metric)
	return true
}

func (mb *MemoryBuffer) Flush() []metrics.Metric {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	
	result := make([]metrics.Metric, len(mb.metrics))
	copy(result, mb.metrics)
	mb.metrics = mb.metrics[:0]
	
	return result
}

func (mb *MemoryBuffer) Size() int {
	mb.mu.RLock()
	defer mb.mu.RUnlock()
	return len(mb.metrics)
}

func NewBadgerStorage(config StorageConfig, logger *zap.Logger) (*BadgerStorage, error) {
	opts := badger.DefaultOptions(config.DataDir)
	opts.Logger = &badgerLogger{logger}
	
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open badger db: %w", err)
	}

	storage := &BadgerStorage{
		db:     db,
		logger: logger,
		buffer: NewMemoryBuffer(config.BufferSize),
		config: config,
	}

	go storage.flushWorker()
	go storage.cleanupWorker()

	return storage, nil
}

func (s *BadgerStorage) Store(metric metrics.Metric) error {
	if !s.buffer.Add(metric) {
		if err := s.flushBuffer(); err != nil {
			s.logger.Error("failed to flush buffer", zap.Error(err))
		}
		if !s.buffer.Add(metric) {
			return fmt.Errorf("buffer overflow")
		}
	}
	return nil
}

func (s *BadgerStorage) StoreBatch(metrics []metrics.Metric) error {
	for _, metric := range metrics {
		if err := s.Store(metric); err != nil {
			return err
		}
	}
	return nil
}

func (s *BadgerStorage) flushWorker() {
	ticker := time.NewTicker(s.config.FlushInterval)
	defer ticker.Stop()

	for range ticker.C {
		if err := s.flushBuffer(); err != nil {
			s.logger.Error("background flush failed", zap.Error(err))
		}
	}
}

func (s *BadgerStorage) flushBuffer() error {
	metricsToFlush := s.buffer.Flush()
	if len(metricsToFlush) == 0 {
		return nil
	}

	return s.db.Update(func(txn *badger.Txn) error {
		for _, metric := range metricsToFlush {
			key := s.buildKey(metric)
			value, err := json.Marshal(metric)
			if err != nil {
				return fmt.Errorf("failed to marshal metric: %w", err)
			}

			entry := badger.NewEntry(key, value).WithTTL(s.config.RetentionPeriod)
			if err := txn.SetEntry(entry); err != nil {
				return fmt.Errorf("failed to store metric: %w", err)
			}
		}
		return nil
	})
}

func (s *BadgerStorage) buildKey(metric metrics.Metric) []byte {
	key := fmt.Sprintf("metric:%s:%d", metric.Name, metric.Timestamp.UnixNano())
	for k, v := range metric.Labels {
		key += fmt.Sprintf(":%s=%s", k, v)
	}
	return []byte(key)
}

func (s *BadgerStorage) Query(req metrics.QueryRequest) ([]metrics.AggregatedMetric, error) {
	var result []metrics.AggregatedMetric

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = true
		it := txn.NewIterator(opts)
		defer it.Close()

		prefix := []byte(fmt.Sprintf("metric:%s:", req.MetricName))
		
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			
			var metric metrics.Metric
			if err := item.Value(func(val []byte) error {
				return json.Unmarshal(val, &metric)
			}); err != nil {
				return err
			}

			if s.matchesQuery(metric, req) {
				// Convert to aggregated metric for now
				// Real aggregation happens in the aggregation engine
				aggMetric := metrics.AggregatedMetric{
					Name:      metric.Name,
					Labels:    metric.Labels,
					Values:    map[metrics.AggregationType]float64{metrics.Sum: metric.Value},
					Timestamp: metric.Timestamp,
				}
				result = append(result, aggMetric)
			}
		}

		return nil
	})

	return result, err
}

func (s *BadgerStorage) matchesQuery(metric metrics.Metric, req metrics.QueryRequest) bool {
	if metric.Timestamp.Before(req.Start) || metric.Timestamp.After(req.End) {
		return false
	}

	for k, v := range req.Labels {
		if metric.Labels[k] != v {
			return false
		}
	}

	return true
}

func (s *BadgerStorage) cleanupWorker() {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		cutoff := time.Now().Add(-s.config.RetentionPeriod)
		s.logger.Info("starting cleanup", zap.Time("cutoff", cutoff))

		err := s.db.RunValueLogGC(0.5)
		if err != nil && err != badger.ErrNoRewrite {
			s.logger.Error("value log GC failed", zap.Error(err))
		}
	}
}

func (s *BadgerStorage) Close() error {
	if err := s.flushBuffer(); err != nil {
		s.logger.Error("final flush failed", zap.Error(err))
	}
	return s.db.Close()
}

type badgerLogger struct {
	logger *zap.Logger
}

func (bl *badgerLogger) Errorf(f string, v ...interface{}) {
	bl.logger.Error(fmt.Sprintf(f, v...))
}

func (bl *badgerLogger) Warningf(f string, v ...interface{}) {
	bl.logger.Warn(fmt.Sprintf(f, v...))
}

func (bl *badgerLogger) Infof(f string, v ...interface{}) {
	bl.logger.Info(fmt.Sprintf(f, v...))
}

func (bl *badgerLogger) Debugf(f string, v ...interface{}) {
	bl.logger.Debug(fmt.Sprintf(f, v...))
}