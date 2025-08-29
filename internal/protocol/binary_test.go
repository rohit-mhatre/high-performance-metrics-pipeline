package protocol

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/metrics-pipeline/pkg/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBinaryEncodeDecode(t *testing.T) {
	testMetrics := []metrics.Metric{
		{
			Name:      "cpu_usage",
			Type:      metrics.Gauge,
			Value:     75.5,
			Labels:    map[string]string{"host": "server1", "region": "us-east-1"},
			Timestamp: time.Now(),
		},
		{
			Name:      "request_count",
			Type:      metrics.Counter,
			Value:     42.0,
			Labels:    map[string]string{"service": "api", "method": "GET"},
			Timestamp: time.Now(),
		},
	}

	encoder := NewBinaryEncoder()
	data, err := encoder.EncodeMetrics(testMetrics)
	require.NoError(t, err)
	require.NotEmpty(t, data)

	reader := bytes.NewReader(data)
	decoder := NewBinaryDecoder(reader)
	
	decodedMetrics, err := decoder.DecodeMetrics()
	require.NoError(t, err)
	require.Len(t, decodedMetrics, len(testMetrics))

	for i, original := range testMetrics {
		decoded := decodedMetrics[i]
		assert.Equal(t, original.Name, decoded.Name)
		assert.Equal(t, original.Type, decoded.Type)
		assert.Equal(t, original.Value, decoded.Value)
		assert.Equal(t, original.Labels, decoded.Labels)
		assert.WithinDuration(t, original.Timestamp, decoded.Timestamp, time.Millisecond)
	}
}

func TestCompressionThreshold(t *testing.T) {
	encoder := NewBinaryEncoder()
	
	smallMetrics := []metrics.Metric{
		{Name: "test", Type: metrics.Counter, Value: 1.0, Timestamp: time.Now()},
	}
	
	largeMetrics := make([]metrics.Metric, 100)
	for i := 0; i < 100; i++ {
		largeMetrics[i] = metrics.Metric{
			Name:      "test_metric_with_very_long_name",
			Type:      metrics.Counter,
			Value:     float64(i),
			Labels:    map[string]string{"very_long_label_key": "very_long_label_value"},
			Timestamp: time.Now(),
		}
	}

	smallData, err := encoder.EncodeMetrics(smallMetrics)
	require.NoError(t, err)
	
	largeData, err := encoder.EncodeMetrics(largeMetrics)
	require.NoError(t, err)

	assert.Less(t, len(smallData), CompressionThreshold)
	assert.Greater(t, len(largeData), len(smallData))
}

func BenchmarkEncoding(b *testing.B) {
	testMetrics := generateTestMetrics(100)
	encoder := NewBinaryEncoder()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := encoder.EncodeMetrics(testMetrics)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecoding(b *testing.B) {
	testMetrics := generateTestMetrics(100)
	encoder := NewBinaryEncoder()
	data, err := encoder.EncodeMetrics(testMetrics)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader := bytes.NewReader(data)
		decoder := NewBinaryDecoder(reader)
		_, err := decoder.DecodeMetrics()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func generateTestMetrics(count int) []metrics.Metric {
	result := make([]metrics.Metric, count)
	
	for i := 0; i < count; i++ {
		result[i] = metrics.Metric{
			Name:  fmt.Sprintf("test_metric_%d", i),
			Type:  metrics.Counter,
			Value: float64(i),
			Labels: map[string]string{
				"service": "test",
				"host":    fmt.Sprintf("host-%d", i%10),
			},
			Timestamp: time.Now(),
		}
	}
	
	return result
}