package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/metrics-pipeline/internal/aggregation"
	"github.com/metrics-pipeline/internal/config"
	"github.com/metrics-pipeline/internal/ingestion"
	"github.com/metrics-pipeline/internal/query"
	"github.com/metrics-pipeline/internal/storage"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

func main() {
	var configPath = flag.String("config", "config.json", "Path to configuration file")
	flag.Parse()

	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	storageConfig := storage.StorageConfig{
		DataDir:         cfg.Storage.DataDir,
		BufferSize:      cfg.Storage.BufferSize,
		FlushInterval:   time.Duration(cfg.Storage.FlushInterval),
		RetentionPeriod: time.Duration(cfg.Storage.RetentionPeriod),
	}

	store, err := storage.NewBadgerStorage(storageConfig, logger)
	if err != nil {
		logger.Fatal("failed to create storage", zap.Error(err))
	}
	defer store.Close()

	aggregationEngine := aggregation.NewEngine(
		cfg.Aggregation.Windows,
		logger,
		cfg.Aggregation.WorkerPoolSize,
	)
	defer aggregationEngine.Stop()

	go func() {
		for aggMetric := range aggregationEngine.GetOutput() {
			if err := store.Store(metrics.Metric{
				Name:      aggMetric.Name,
				Type:      metrics.Gauge,
				Value:     aggMetric.Values[aggMetric.Window.Type],
				Labels:    aggMetric.Labels,
				Timestamp: aggMetric.Timestamp,
			}); err != nil {
				logger.Error("failed to store aggregated metric", zap.Error(err))
			}
		}
	}()

	serverConfig := ingestion.ServerConfig{
		HTTPPort:       cfg.Server.HTTPPort,
		TCPPort:        cfg.Server.TCPPort,
		ReadTimeout:    time.Duration(cfg.Server.ReadTimeout),
		WriteTimeout:   time.Duration(cfg.Server.WriteTimeout),
		MaxConnections: cfg.Server.MaxConnections,
	}

	server := ingestion.NewServer(serverConfig, store, aggregationEngine, logger)

	queryAPI := query.NewAPI(store, logger)
	mux := http.NewServeMux()
	queryAPI.RegisterRoutes(mux)

	queryServer := &http.Server{
		Addr:    ":8082",
		Handler: mux,
	}

	if err := server.Start(); err != nil {
		logger.Fatal("failed to start ingestion server", zap.Error(err))
	}

	go func() {
		logger.Info("starting query API server on :8082")
		if err := queryServer.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("query server error", zap.Error(err))
		}
	}()

	logger.Info("metrics pipeline server started successfully")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := queryServer.Shutdown(ctx); err != nil {
		logger.Error("query server shutdown error", zap.Error(err))
	}

	if err := server.Stop(); err != nil {
		logger.Error("ingestion server stop error", zap.Error(err))
	}

	logger.Info("server stopped gracefully")
}