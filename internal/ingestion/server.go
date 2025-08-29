package ingestion

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metrics-pipeline/internal/aggregation"
	"github.com/metrics-pipeline/internal/protocol"
	"github.com/metrics-pipeline/internal/storage"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

type Server struct {
	httpServer   *http.Server
	tcpListener  net.Listener
	storage      storage.Storage
	aggregator   *aggregation.Engine
	logger       *zap.Logger
	config       ServerConfig
	stats        *ServerStats
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

type ServerConfig struct {
	HTTPPort       int
	TCPPort        int
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	MaxConnections int
}

type ServerStats struct {
	MetricsReceived   int64
	MetricsProcessed  int64
	BytesReceived     int64
	ConnectionsActive int64
	Errors           int64
}

func NewServer(config ServerConfig, storage storage.Storage, aggregator *aggregation.Engine, logger *zap.Logger) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	
	server := &Server{
		storage:    storage,
		aggregator: aggregator,
		logger:     logger,
		config:     config,
		stats:      &ServerStats{},
		ctx:        ctx,
		cancel:     cancel,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", server.handleHTTPMetrics)
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/stats", server.handleStats)

	server.httpServer = &http.Server{
		Addr:         fmt.Sprintf(":%d", config.HTTPPort),
		Handler:      mux,
		ReadTimeout:  config.ReadTimeout,
		WriteTimeout: config.WriteTimeout,
	}

	return server
}

func (s *Server) Start() error {
	var err error
	s.tcpListener, err = net.Listen("tcp", fmt.Sprintf(":%d", s.config.TCPPort))
	if err != nil {
		return fmt.Errorf("failed to start TCP listener: %w", err)
	}

	s.wg.Add(1)
	go s.serveTCP()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpServer.ListenAndServe(); err != http.ErrServerClosed {
			s.logger.Error("HTTP server error", zap.Error(err))
		}
	}()

	s.logger.Info("servers started", 
		zap.Int("http_port", s.config.HTTPPort),
		zap.Int("tcp_port", s.config.TCPPort))

	return nil
}

func (s *Server) serveTCP() {
	defer s.wg.Done()
	
	for {
		conn, err := s.tcpListener.Accept()
		if err != nil {
			select {
			case <-s.ctx.Done():
				return
			default:
				s.logger.Error("failed to accept TCP connection", zap.Error(err))
				continue
			}
		}

		if atomic.LoadInt64(&s.stats.ConnectionsActive) >= int64(s.config.MaxConnections) {
			conn.Close()
			continue
		}

		s.wg.Add(1)
		go s.handleTCPConnection(conn)
	}
}

func (s *Server) handleTCPConnection(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()
	
	atomic.AddInt64(&s.stats.ConnectionsActive, 1)
	defer atomic.AddInt64(&s.stats.ConnectionsActive, -1)

	conn.SetReadDeadline(time.Now().Add(s.config.ReadTimeout))
	decoder := protocol.NewBinaryDecoder(conn)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		metrics, err := decoder.DecodeMetrics()
		if err != nil {
			if err != io.EOF {
				s.logger.Error("failed to decode metrics", zap.Error(err))
				atomic.AddInt64(&s.stats.Errors, 1)
			}
			return
		}

		s.processMetrics(metrics)
		conn.SetReadDeadline(time.Now().Add(s.config.ReadTimeout))
	}
}

func (s *Server) handleHTTPMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var batch []metrics.Metric
	if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		atomic.AddInt64(&s.stats.Errors, 1)
		return
	}

	s.processMetrics(batch)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) processMetrics(metricsBatch []metrics.Metric) {
	atomic.AddInt64(&s.stats.MetricsReceived, int64(len(metricsBatch)))

	if err := s.storage.StoreBatch(metricsBatch); err != nil {
		s.logger.Error("failed to store metrics", zap.Error(err))
		atomic.AddInt64(&s.stats.Errors, 1)
		return
	}

	s.aggregator.ProcessBatch(metricsBatch)
	atomic.AddInt64(&s.stats.MetricsProcessed, int64(len(metricsBatch)))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	health := map[string]interface{}{
		"status":    "healthy",
		"timestamp": time.Now(),
		"uptime":    time.Since(time.Now()), // This would be actual uptime in real implementation
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(health)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := map[string]int64{
		"metrics_received":    atomic.LoadInt64(&s.stats.MetricsReceived),
		"metrics_processed":   atomic.LoadInt64(&s.stats.MetricsProcessed),
		"bytes_received":      atomic.LoadInt64(&s.stats.BytesReceived),
		"connections_active":  atomic.LoadInt64(&s.stats.ConnectionsActive),
		"errors":              atomic.LoadInt64(&s.stats.Errors),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (s *Server) Stop() error {
	s.cancel()

	if err := s.httpServer.Shutdown(s.ctx); err != nil {
		s.logger.Error("HTTP server shutdown error", zap.Error(err))
	}

	if err := s.tcpListener.Close(); err != nil {
		s.logger.Error("TCP listener close error", zap.Error(err))
	}

	s.wg.Wait()
	s.logger.Info("server stopped")
	return nil
}