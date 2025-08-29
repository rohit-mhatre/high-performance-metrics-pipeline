package aggregation

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

type Engine struct {
	windows    []metrics.AggregationWindow
	aggregates map[string]*TimeSeriesAggregator
	mu         sync.RWMutex
	logger     *zap.Logger
	inputChan  chan metrics.Metric
	outputChan chan metrics.AggregatedMetric
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

type TimeSeriesAggregator struct {
	name      string
	labels    map[string]string
	windows   map[time.Duration]*WindowAggregator
	mu        sync.RWMutex
	lastSeen  time.Time
}

type WindowAggregator struct {
	window     metrics.AggregationWindow
	buckets    map[int64]*BucketAggregator
	mu         sync.RWMutex
	lastFlush  time.Time
}

type BucketAggregator struct {
	sum     float64
	count   int64
	min     float64
	max     float64
	values  []float64
	mu      sync.RWMutex
}

func NewEngine(windows []metrics.AggregationWindow, logger *zap.Logger, workerCount int) *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	
	engine := &Engine{
		windows:    windows,
		aggregates: make(map[string]*TimeSeriesAggregator),
		logger:     logger,
		inputChan:  make(chan metrics.Metric, 10000),
		outputChan: make(chan metrics.AggregatedMetric, 1000),
		ctx:        ctx,
		cancel:     cancel,
	}

	for i := 0; i < workerCount; i++ {
		engine.wg.Add(1)
		go engine.worker()
	}

	engine.wg.Add(1)
	go engine.flushWorker()

	return engine
}

func (e *Engine) Process(metric metrics.Metric) {
	select {
	case e.inputChan <- metric:
	case <-e.ctx.Done():
	default:
		e.logger.Warn("input channel full, dropping metric")
	}
}

func (e *Engine) ProcessBatch(metrics []metrics.Metric) {
	for _, metric := range metrics {
		e.Process(metric)
	}
}

func (e *Engine) GetOutput() <-chan metrics.AggregatedMetric {
	return e.outputChan
}

func (e *Engine) worker() {
	defer e.wg.Done()
	
	for {
		select {
		case metric := <-e.inputChan:
			e.processMetric(metric)
		case <-e.ctx.Done():
			return
		}
	}
}

func (e *Engine) processMetric(metric metrics.Metric) {
	key := e.buildAggregatorKey(metric)
	
	e.mu.Lock()
	aggregator, exists := e.aggregates[key]
	if !exists {
		aggregator = e.createAggregator(metric)
		e.aggregates[key] = aggregator
	}
	e.mu.Unlock()
	
	aggregator.AddMetric(metric)
}

func (e *Engine) buildAggregatorKey(metric metrics.Metric) string {
	key := metric.Name
	for k, v := range metric.Labels {
		key += fmt.Sprintf(":%s=%s", k, v)
	}
	return key
}

func (e *Engine) createAggregator(metric metrics.Metric) *TimeSeriesAggregator {
	aggregator := &TimeSeriesAggregator{
		name:     metric.Name,
		labels:   make(map[string]string),
		windows:  make(map[time.Duration]*WindowAggregator),
		lastSeen: time.Now(),
	}
	
	for k, v := range metric.Labels {
		aggregator.labels[k] = v
	}
	
	for _, window := range e.windows {
		aggregator.windows[window.Duration] = &WindowAggregator{
			window:    window,
			buckets:   make(map[int64]*BucketAggregator),
			lastFlush: time.Now(),
		}
	}
	
	return aggregator
}

func (ts *TimeSeriesAggregator) AddMetric(metric metrics.Metric) {
	ts.mu.Lock()
	ts.lastSeen = time.Now()
	ts.mu.Unlock()
	
	for _, windowAgg := range ts.windows {
		windowAgg.AddMetric(metric)
	}
}

func (wa *WindowAggregator) AddMetric(metric metrics.Metric) {
	bucketTime := metric.Timestamp.Truncate(wa.window.Duration)
	bucketKey := bucketTime.Unix()
	
	wa.mu.Lock()
	bucket, exists := wa.buckets[bucketKey]
	if !exists {
		bucket = &BucketAggregator{
			min:    math.Inf(1),
			max:    math.Inf(-1),
			values: make([]float64, 0, 1000),
		}
		wa.buckets[bucketKey] = bucket
	}
	wa.mu.Unlock()
	
	bucket.AddValue(metric.Value)
}

func (ba *BucketAggregator) AddValue(value float64) {
	ba.mu.Lock()
	defer ba.mu.Unlock()
	
	ba.sum += value
	ba.count++
	
	if value < ba.min {
		ba.min = value
	}
	if value > ba.max {
		ba.max = value
	}
	
	if len(ba.values) < cap(ba.values) {
		ba.values = append(ba.values, value)
	}
}

func (ba *BucketAggregator) GetAggregatedValue(aggType metrics.AggregationType) float64 {
	ba.mu.RLock()
	defer ba.mu.RUnlock()
	
	switch aggType {
	case metrics.Sum:
		return ba.sum
	case metrics.Average:
		if ba.count == 0 {
			return 0
		}
		return ba.sum / float64(ba.count)
	case metrics.Min:
		if math.IsInf(ba.min, 1) {
			return 0
		}
		return ba.min
	case metrics.Max:
		if math.IsInf(ba.max, -1) {
			return 0
		}
		return ba.max
	case metrics.Count:
		return float64(ba.count)
	case metrics.P50, metrics.P90, metrics.P95, metrics.P99:
		return ba.calculatePercentile(aggType)
	default:
		return 0
	}
}

func (ba *BucketAggregator) calculatePercentile(aggType metrics.AggregationType) float64 {
	if len(ba.values) == 0 {
		return 0
	}
	
	sorted := make([]float64, len(ba.values))
	copy(sorted, ba.values)
	sort.Float64s(sorted)
	
	var percentile float64
	switch aggType {
	case metrics.P50:
		percentile = 0.5
	case metrics.P90:
		percentile = 0.9
	case metrics.P95:
		percentile = 0.95
	case metrics.P99:
		percentile = 0.99
	default:
		return 0
	}
	
	index := int(percentile * float64(len(sorted)))
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	
	return sorted[index]
}

func (e *Engine) flushWorker() {
	defer e.wg.Done()
	
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	
	for {
		select {
		case <-ticker.C:
			e.flushAggregates()
		case <-e.ctx.Done():
			return
		}
	}
}

func (e *Engine) flushAggregates() {
	now := time.Now()
	
	e.mu.RLock()
	aggregators := make([]*TimeSeriesAggregator, 0, len(e.aggregates))
	for _, agg := range e.aggregates {
		aggregators = append(aggregators, agg)
	}
	e.mu.RUnlock()
	
	for _, aggregator := range aggregators {
		for duration, windowAgg := range aggregator.windows {
			windowAgg.mu.Lock()
			for bucketTime, bucket := range windowAgg.buckets {
				bucketTimestamp := time.Unix(bucketTime, 0)
				if now.Sub(bucketTimestamp) >= duration {
					aggMetric := metrics.AggregatedMetric{
						Name:      aggregator.name,
						Labels:    aggregator.labels,
						Values:    make(map[metrics.AggregationType]float64),
						Window:    windowAgg.window,
						Timestamp: bucketTimestamp,
					}
					
					aggMetric.Values[windowAgg.window.Type] = bucket.GetAggregatedValue(windowAgg.window.Type)
					
					select {
					case e.outputChan <- aggMetric:
					default:
						e.logger.Warn("output channel full, dropping aggregated metric")
					}
					
					delete(windowAgg.buckets, bucketTime)
				}
			}
			windowAgg.mu.Unlock()
		}
	}
}

func (e *Engine) Stop() {
	e.cancel()
	close(e.inputChan)
	e.wg.Wait()
	close(e.outputChan)
}