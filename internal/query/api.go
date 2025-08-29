package query

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/metrics-pipeline/internal/storage"
	"github.com/metrics-pipeline/pkg/metrics"
	"go.uber.org/zap"
)

type API struct {
	storage storage.Storage
	logger  *zap.Logger
}

func NewAPI(storage storage.Storage, logger *zap.Logger) *API {
	return &API{
		storage: storage,
		logger:  logger,
	}
}

func (api *API) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/query", api.handleQuery)
	mux.HandleFunc("/api/v1/query_range", api.handleQueryRange)
	mux.HandleFunc("/api/v1/metrics", api.handleListMetrics)
}

func (api *API) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req metrics.QueryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.logger.Error("failed to decode query request", zap.Error(err))
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if err := api.validateQueryRequest(req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	results, err := api.storage.Query(req)
	if err != nil {
		api.logger.Error("query failed", zap.Error(err))
		http.Error(w, "Query failed", http.StatusInternalServerError)
		return
	}

	response := metrics.QueryResponse{
		Metrics: results,
		Count:   len(results),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		api.logger.Error("failed to encode response", zap.Error(err))
	}
}

func (api *API) handleQueryRange(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	
	metricName := query.Get("metric")
	if metricName == "" {
		http.Error(w, "metric parameter required", http.StatusBadRequest)
		return
	}

	startStr := query.Get("start")
	endStr := query.Get("end")
	stepStr := query.Get("step")

	start, err := api.parseTime(startStr)
	if err != nil {
		http.Error(w, "invalid start time", http.StatusBadRequest)
		return
	}

	end, err := api.parseTime(endStr)
	if err != nil {
		http.Error(w, "invalid end time", http.StatusBadRequest)
		return
	}

	step := time.Minute
	if stepStr != "" {
		step, err = time.ParseDuration(stepStr)
		if err != nil {
			http.Error(w, "invalid step duration", http.StatusBadRequest)
			return
		}
	}

	labels := make(map[string]string)
	for key, values := range query {
		if key != "metric" && key != "start" && key != "end" && key != "step" && len(values) > 0 {
			labels[key] = values[0]
		}
	}

	req := metrics.QueryRequest{
		MetricName: metricName,
		Labels:     labels,
		Start:      start,
		End:        end,
		Step:       step,
	}

	results, err := api.storage.Query(req)
	if err != nil {
		api.logger.Error("range query failed", zap.Error(err))
		http.Error(w, "Query failed", http.StatusInternalServerError)
		return
	}

	rangeResults := api.groupByTimeRange(results, step, start, end)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(rangeResults); err != nil {
		api.logger.Error("failed to encode range response", zap.Error(err))
	}
}

func (api *API) handleListMetrics(w http.ResponseWriter, r *http.Request) {
	// This would typically query the storage layer for available metric names
	// For now, return a simple response
	now := time.Now()
	req := metrics.QueryRequest{
		Start: now.Add(-24 * time.Hour),
		End:   now,
	}

	results, err := api.storage.Query(req)
	if err != nil {
		api.logger.Error("failed to list metrics", zap.Error(err))
		http.Error(w, "Failed to retrieve metrics", http.StatusInternalServerError)
		return
	}

	// Extract unique metric names
	metricNames := make(map[string]bool)
	for _, result := range results {
		metricNames[result.Name] = true
	}

	names := make([]string, 0, len(metricNames))
	for name := range metricNames {
		names = append(names, name)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string][]string{"metrics": names})
}

func (api *API) validateQueryRequest(req metrics.QueryRequest) error {
	if req.MetricName == "" {
		return fmt.Errorf("metric name is required")
	}

	if req.Start.After(req.End) {
		return fmt.Errorf("start time must be before end time")
	}

	maxRange := 7 * 24 * time.Hour
	if req.End.Sub(req.Start) > maxRange {
		return fmt.Errorf("query range too large, maximum is %v", maxRange)
	}

	return nil
}

func (api *API) parseTime(timeStr string) (time.Time, error) {
	if timeStr == "" {
		return time.Time{}, fmt.Errorf("time string is empty")
	}

	// Try Unix timestamp first
	if timestamp, err := strconv.ParseInt(timeStr, 10, 64); err == nil {
		return time.Unix(timestamp, 0), nil
	}

	// Try RFC3339 format
	if t, err := time.Parse(time.RFC3339, timeStr); err == nil {
		return t, nil
	}

	// Try relative time (e.g., "1h", "30m")
	if duration, err := time.ParseDuration(timeStr); err == nil {
		return time.Now().Add(-duration), nil
	}

	return time.Time{}, fmt.Errorf("invalid time format")
}

func (api *API) groupByTimeRange(metrics []metrics.AggregatedMetric, step time.Duration, start, end time.Time) map[string][]TimePoint {
	grouped := make(map[string][]TimePoint)

	for current := start; current.Before(end); current = current.Add(step) {
		rangeEnd := current.Add(step)
		
		for _, metric := range metrics {
			if metric.Timestamp.After(current) && metric.Timestamp.Before(rangeEnd) {
				seriesKey := api.buildSeriesKey(metric)
				if _, exists := grouped[seriesKey]; !exists {
					grouped[seriesKey] = make([]TimePoint, 0)
				}
				
				for aggType, value := range metric.Values {
					point := TimePoint{
						Timestamp: current.Unix(),
						Value:     value,
						Type:      aggType,
					}
					grouped[seriesKey] = append(grouped[seriesKey], point)
				}
			}
		}
	}

	return grouped
}

func (api *API) buildSeriesKey(metric metrics.AggregatedMetric) string {
	key := metric.Name
	for k, v := range metric.Labels {
		key += fmt.Sprintf(":%s=%s", k, v)
	}
	return key
}

type TimePoint struct {
	Timestamp int64                  `json:"timestamp"`
	Value     float64               `json:"value"`
	Type      metrics.AggregationType `json:"type"`
}

type RangeQueryResponse struct {
	Status string                        `json:"status"`
	Data   map[string][]TimePoint       `json:"data"`
}