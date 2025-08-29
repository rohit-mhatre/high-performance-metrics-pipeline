package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"time"

	"github.com/metrics-pipeline/internal/protocol"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

func main() {
	var (
		httpAddr     = flag.String("http", "localhost:8080", "HTTP server address")
		tcpAddr      = flag.String("tcp", "localhost:8081", "TCP server address")
		mode         = flag.String("mode", "http", "Protocol mode: http or tcp")
		rate         = flag.Int("rate", 100, "Metrics per second")
		duration     = flag.Duration("duration", 30*time.Second, "Test duration")
		metricName   = flag.String("metric", "test_metric", "Metric name to send")
	)
	flag.Parse()

	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	switch *mode {
	case "http":
		runHTTPClient(*httpAddr, *rate, *duration, *metricName, logger)
	case "tcp":
		runTCPClient(*tcpAddr, *rate, *duration, *metricName, logger)
	default:
		logger.Fatal("invalid mode", zap.String("mode", *mode))
	}
}

func runHTTPClient(addr string, rate int, duration time.Duration, metricName string, logger *zap.Logger) {
	client := &http.Client{Timeout: 10 * time.Second}
	
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	
	timeout := time.After(duration)
	sent := 0

	logger.Info("starting HTTP client", 
		zap.String("address", addr),
		zap.Int("rate", rate),
		zap.Duration("duration", duration))

	for {
		select {
		case <-ticker.C:
			batch := generateMetricBatch(metricName, 10)
			if err := sendHTTPBatch(client, addr, batch); err != nil {
				logger.Error("failed to send HTTP batch", zap.Error(err))
			} else {
				sent += len(batch)
			}
		case <-timeout:
			logger.Info("HTTP client finished", zap.Int("metrics_sent", sent))
			return
		}
	}
}

func runTCPClient(addr string, rate int, duration time.Duration, metricName string, logger *zap.Logger) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		logger.Fatal("failed to connect to TCP server", zap.Error(err))
	}
	defer conn.Close()

	encoder := protocol.NewBinaryEncoder()
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	
	timeout := time.After(duration)
	sent := 0

	logger.Info("starting TCP client", 
		zap.String("address", addr),
		zap.Int("rate", rate),
		zap.Duration("duration", duration))

	for {
		select {
		case <-ticker.C:
			batch := generateMetricBatch(metricName, 10)
			data, err := encoder.EncodeMetrics(batch)
			if err != nil {
				logger.Error("failed to encode metrics", zap.Error(err))
				continue
			}

			if _, err := conn.Write(data); err != nil {
				logger.Error("failed to send TCP data", zap.Error(err))
				return
			}
			sent += len(batch)
			
		case <-timeout:
			logger.Info("TCP client finished", zap.Int("metrics_sent", sent))
			return
		}
	}
}

func generateMetricBatch(baseName string, count int) []metrics.Metric {
	batch := make([]metrics.Metric, count)
	
	for i := 0; i < count; i++ {
		labels := map[string]string{
			"service":     fmt.Sprintf("service-%d", rand.Intn(5)),
			"environment": []string{"prod", "staging", "dev"}[rand.Intn(3)],
			"region":      []string{"us-east-1", "us-west-2", "eu-west-1"}[rand.Intn(3)],
		}

		batch[i] = metrics.Metric{
			Name:      fmt.Sprintf("%s_%d", baseName, rand.Intn(10)),
			Type:      metrics.Counter,
			Value:     rand.Float64() * 100,
			Labels:    labels,
			Timestamp: time.Now(),
		}
	}
	
	return batch
}

func sendHTTPBatch(client *http.Client, addr string, batch []metrics.Metric) error {
	data, err := json.Marshal(batch)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("http://%s/metrics", addr)
	resp, err := client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP error: %s", resp.Status)
	}

	return nil
}