package config

import (
	"encoding/json"
	"os"
	"time"

	"github.com/metrics-pipeline/pkg/metrics"
)

type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v interface{}
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch value := v.(type) {
	case float64:
		*d = Duration(time.Duration(value))
		return nil
	case string:
		tmp, err := time.ParseDuration(value)
		if err != nil {
			return err
		}
		*d = Duration(tmp)
		return nil
	default:
		return nil
	}
}

type Config struct {
	Server     ServerConfig     `json:"server"`
	Storage    StorageConfig    `json:"storage"`
	Aggregation AggregationConfig `json:"aggregation"`
	Logging    LoggingConfig    `json:"logging"`
}

type ServerConfig struct {
	HTTPPort       int      `json:"http_port"`
	TCPPort        int      `json:"tcp_port"`
	ReadTimeout    Duration `json:"read_timeout"`
	WriteTimeout   Duration `json:"write_timeout"`
	MaxConnections int      `json:"max_connections"`
}

type StorageConfig struct {
	DataDir          string   `json:"data_dir"`
	RetentionPeriod  Duration `json:"retention_period"`
	CompressionLevel int      `json:"compression_level"`
	FlushInterval    Duration `json:"flush_interval"`
	BufferSize       int      `json:"buffer_size"`
}

type AggregationConfig struct {
	Windows        []metrics.AggregationWindow `json:"windows"`
	FlushInterval  Duration                    `json:"flush_interval"`
	WorkerPoolSize int                         `json:"worker_pool_size"`
	BatchSize      int                         `json:"batch_size"`
}

type LoggingConfig struct {
	Level  string `json:"level"`
	Format string `json:"format"`
}

func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			HTTPPort:       8080,
			TCPPort:        8081,
			ReadTimeout:    Duration(30 * time.Second),
			WriteTimeout:   Duration(30 * time.Second),
			MaxConnections: 1000,
		},
		Storage: StorageConfig{
			DataDir:          "./data",
			RetentionPeriod:  Duration(24 * time.Hour),
			CompressionLevel: 4,
			FlushInterval:    Duration(10 * time.Second),
			BufferSize:       10000,
		},
		Aggregation: AggregationConfig{
			Windows: []metrics.AggregationWindow{
				{Duration: time.Second, Type: metrics.Sum},
				{Duration: 5 * time.Second, Type: metrics.Average},
				{Duration: time.Minute, Type: metrics.Sum},
				{Duration: 5 * time.Minute, Type: metrics.Average},
			},
			FlushInterval:  Duration(time.Second),
			WorkerPoolSize: 4,
			BatchSize:      100,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return DefaultConfig(), nil
	}

	var config Config
	if err := json.Unmarshal(data, &config); err != nil {
		return nil, err
	}

	return &config, nil
}

func (c *Config) Save(path string) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(path, data, 0644)
}