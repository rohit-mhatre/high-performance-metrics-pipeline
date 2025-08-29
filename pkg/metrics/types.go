package metrics

import (
	"time"
)

type MetricType uint8

const (
	Counter MetricType = iota
	Gauge
	Histogram
	Summary
)

type Metric struct {
	Name      string            `json:"name"`
	Type      MetricType        `json:"type"`
	Value     float64           `json:"value"`
	Labels    map[string]string `json:"labels,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

type AggregationWindow struct {
	Duration time.Duration `json:"duration"`
	Type     AggregationType `json:"type"`
}

type AggregationType uint8

const (
	Sum AggregationType = iota
	Average
	Min
	Max
	Count
	P50
	P90
	P95
	P99
)

type AggregatedMetric struct {
	Name      string                 `json:"name"`
	Labels    map[string]string      `json:"labels,omitempty"`
	Values    map[AggregationType]float64 `json:"values"`
	Window    AggregationWindow      `json:"window"`
	Timestamp time.Time              `json:"timestamp"`
}

type QueryRequest struct {
	MetricName string            `json:"metric_name"`
	Labels     map[string]string `json:"labels,omitempty"`
	Start      time.Time         `json:"start"`
	End        time.Time         `json:"end"`
	Aggregation *AggregationType `json:"aggregation,omitempty"`
	Step       time.Duration     `json:"step,omitempty"`
}

type QueryResponse struct {
	Metrics []AggregatedMetric `json:"metrics"`
	Count   int               `json:"count"`
}