package aggregation

import (
	"math"
	"testing"
	"time"

	"github.com/metrics-pipeline/pkg/metrics"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestAggregationEngine(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	
	windows := []metrics.AggregationWindow{
		{Duration: time.Second, Type: metrics.Sum},
		{Duration: time.Minute, Type: metrics.Average},
	}

	engine := NewEngine(windows, logger, 2)
	defer engine.Stop()

	testMetric := metrics.Metric{
		Name:      "test_counter",
		Type:      metrics.Counter,
		Value:     10.0,
		Labels:    map[string]string{"service": "test"},
		Timestamp: time.Now(),
	}

	engine.Process(testMetric)

	time.Sleep(100 * time.Millisecond)

	select {
	case aggMetric := <-engine.GetOutput():
		assert.Equal(t, testMetric.Name, aggMetric.Name)
		assert.Equal(t, testMetric.Labels, aggMetric.Labels)
		assert.Contains(t, aggMetric.Values, windows[0].Type)
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for aggregated metric")
	}
}

func TestBucketAggregator(t *testing.T) {
	bucket := &BucketAggregator{
		min:    math.Inf(1),
		max:    math.Inf(-1),
		values: make([]float64, 0, 100),
	}

	values := []float64{1.0, 2.0, 3.0, 4.0, 5.0}
	for _, v := range values {
		bucket.AddValue(v)
	}

	assert.Equal(t, 15.0, bucket.GetAggregatedValue(metrics.Sum))
	assert.Equal(t, 3.0, bucket.GetAggregatedValue(metrics.Average))
	assert.Equal(t, 1.0, bucket.GetAggregatedValue(metrics.Min))
	assert.Equal(t, 5.0, bucket.GetAggregatedValue(metrics.Max))
	assert.Equal(t, 5.0, bucket.GetAggregatedValue(metrics.Count))
}

func BenchmarkAggregationEngine(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	windows := []metrics.AggregationWindow{
		{Duration: time.Second, Type: metrics.Sum},
	}

	engine := NewEngine(windows, logger, 4)
	defer engine.Stop()

	testMetric := metrics.Metric{
		Name:      "benchmark_metric",
		Type:      metrics.Counter,
		Value:     1.0,
		Labels:    map[string]string{"test": "benchmark"},
		Timestamp: time.Now(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		engine.Process(testMetric)
	}
}