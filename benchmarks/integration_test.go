package benchmarks

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/metrics-pipeline/internal/aggregation"
	"github.com/metrics-pipeline/internal/config"
	"github.com/metrics-pipeline/internal/ingestion"
	"github.com/metrics-pipeline/internal/protocol"
	"github.com/metrics-pipeline/internal/storage"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

func BenchmarkFullPipeline(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = "/tmp/benchmark_data"
	defer os.RemoveAll(cfg.Storage.DataDir)
	
	storageConfig := storage.StorageConfig{
		DataDir:         cfg.Storage.DataDir,
		BufferSize:      cfg.Storage.BufferSize,
		FlushInterval:   cfg.Storage.FlushInterval,
		RetentionPeriod: cfg.Storage.RetentionPeriod,
	}

	store, err := storage.NewBadgerStorage(storageConfig, logger)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	engine := aggregation.NewEngine(cfg.Aggregation.Windows, logger, cfg.Aggregation.WorkerPoolSize)
	defer engine.Stop()

	serverConfig := ingestion.ServerConfig{
		HTTPPort:       0, // Don't start actual servers
		TCPPort:        0,
		ReadTimeout:    cfg.Server.ReadTimeout,
		WriteTimeout:   cfg.Server.WriteTimeout,
		MaxConnections: cfg.Server.MaxConnections,
	}

	server := ingestion.NewServer(serverConfig, store, engine, logger)

	testMetrics := generateBenchmarkMetrics(100, 10)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.StoreBatch(testMetrics)
		engine.ProcessBatch(testMetrics)
	}
}

func BenchmarkProtocolThroughput(b *testing.B) {
	encoder := protocol.NewBinaryEncoder()
	testMetrics := generateBenchmarkMetrics(1000, 5) // 1000 metrics with 5 labels each

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := encoder.EncodeMetrics(testMetrics)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	
	bytesPerOp := calculateMetricSize(testMetrics[0]) * int64(len(testMetrics))
	b.SetBytes(bytesPerOp)
}

func BenchmarkAggregationThroughput(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	windows := []metrics.AggregationWindow{
		{Duration: time.Second, Type: metrics.Sum},
		{Duration: time.Minute, Type: metrics.Average},
	}

	engine := aggregation.NewEngine(windows, logger, 8)
	defer engine.Stop()

	testMetric := metrics.Metric{
		Name:      "benchmark_metric",
		Type:      metrics.Counter,
		Value:     1.0,
		Labels:    map[string]string{"service": "test", "host": "benchmark"},
		Timestamp: time.Now(),
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// Process through the normal channel
			engine.Process(testMetric)
		}
	})
}

func BenchmarkStorageWrite(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	storageConfig := storage.StorageConfig{
		DataDir:         "/tmp/storage_bench",
		BufferSize:      10000,
		FlushInterval:   time.Second,
		RetentionPeriod: time.Hour,
	}
	defer os.RemoveAll(storageConfig.DataDir)

	store, err := storage.NewBadgerStorage(storageConfig, logger)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	testMetrics := generateBenchmarkMetrics(100, 3)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := store.StoreBatch(testMetrics)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStorageQuery(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	storageConfig := storage.StorageConfig{
		DataDir:         "/tmp/query_bench",
		BufferSize:      10000,
		FlushInterval:   time.Second,
		RetentionPeriod: time.Hour,
	}
	defer os.RemoveAll(storageConfig.DataDir)

	store, err := storage.NewBadgerStorage(storageConfig, logger)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	// Populate with test data
	testMetrics := generateBenchmarkMetrics(1000, 3)
	store.StoreBatch(testMetrics)
	time.Sleep(100 * time.Millisecond) // Allow buffer to flush

	req := metrics.QueryRequest{
		MetricName: "benchmark_metric_0",
		Start:      time.Now().Add(-time.Hour),
		End:        time.Now(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := store.Query(req)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConcurrentIngestion(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = "/tmp/concurrent_bench"
	defer os.RemoveAll(cfg.Storage.DataDir)
	
	storageConfig := storage.StorageConfig{
		DataDir:         cfg.Storage.DataDir,
		BufferSize:      100000, // Large buffer for high concurrency
		FlushInterval:   time.Second,
		RetentionPeriod: time.Hour,
	}

	store, err := storage.NewBadgerStorage(storageConfig, logger)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	engine := aggregation.NewEngine(cfg.Aggregation.Windows, logger, 16)
	defer engine.Stop()

	testMetrics := generateBenchmarkMetrics(10, 2) // Smaller batches for concurrent test

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			store.StoreBatch(testMetrics)
			engine.ProcessBatch(testMetrics)
		}
	})
}

func generateBenchmarkMetrics(count int, labelCount int) []metrics.Metric {
	result := make([]metrics.Metric, count)
	
	services := []string{"api", "web", "worker", "db", "cache"}
	regions := []string{"us-east-1", "us-west-2", "eu-west-1"}
	
	for i := 0; i < count; i++ {
		labels := make(map[string]string)
		
		// Add some realistic labels
		labels["service"] = services[rand.Intn(len(services))]
		labels["region"] = regions[rand.Intn(len(regions))]
		labels["instance"] = fmt.Sprintf("i-%d", rand.Intn(100))
		
		// Add additional labels up to labelCount
		for j := 3; j < labelCount; j++ {
			labels[fmt.Sprintf("label_%d", j)] = fmt.Sprintf("value_%d", rand.Intn(10))
		}
		
		result[i] = metrics.Metric{
			Name:      fmt.Sprintf("benchmark_metric_%d", i%20), // 20 different metric names
			Type:      metrics.Counter,
			Value:     rand.Float64() * 100,
			Labels:    labels,
			Timestamp: time.Now().Add(time.Duration(rand.Intn(3600)) * time.Second),
		}
	}
	
	return result
}

func calculateMetricSize(metric metrics.Metric) int64 {
	size := int64(len(metric.Name) + 8 + 8 + 1) // name + value + timestamp + type
	for k, v := range metric.Labels {
		size += int64(len(k) + len(v) + 4) // key + value + length headers
	}
	return size
}

