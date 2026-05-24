package service

import (
	"encoding/json"
	"log"
	"net/http"
)

type HTTPConfig struct {
	Addr string `yaml:"addr"`
}

type HTTPServer struct {
	cfg        *HTTPConfig
	redis      *RedisClient
	mqttRemote *RemoteMQTTClient
	server     *http.Server
}

type DLQRetryRequest struct {
	Count int `json:"count"`
}

type DLQRetryResponse struct {
	Success int    `json:"success"`
	Failed  int    `json:"failed"`
	Total   int64  `json:"total"`
	Message string `json:"message"`
}

func NewHTTPServer(cfg *HTTPConfig, redis *RedisClient, mqttRemote *RemoteMQTTClient) *HTTPServer {
	return &HTTPServer{
		cfg:        cfg,
		redis:      redis,
		mqttRemote: mqttRemote,
	}
}

func (h *HTTPServer) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/dlq/retry", h.handleDLQRetry)
	mux.HandleFunc("/api/dlq/size", h.handleDLQSize)

	h.server = &http.Server{
		Addr:    h.cfg.Addr,
		Handler: mux,
	}

	log.Printf("HTTP server starting on %s", h.cfg.Addr)
	go func() {
		if err := h.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	return nil
}

func (h *HTTPServer) handleDLQRetry(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodPost {
		http.Error(w, `{"error": "method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	var req DLQRetryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		req.Count = 10
	}

	if req.Count <= 0 {
		req.Count = 10
	}

	messages, err := h.redis.GetDLQMessages(int64(req.Count))
	if err != nil {
		log.Printf("Error getting DLQ messages: %v", err)
		http.Error(w, `{"error": "failed to get DLQ messages"}`, http.StatusInternalServerError)
		return
	}

	successCount := 0
	failedCount := 0

	for _, msg := range messages {
		err := h.mqttRemote.Publish(msg.Topic, []byte(msg.Payload))
		if err != nil {
			log.Printf("Failed to retry DLQ message: topic=%s, error=%v", msg.Topic, err)
			failedCount++
		} else {
			if err := h.redis.RemoveDLQMessage(msg); err != nil {
				log.Printf("Failed to remove DLQ message: %v", err)
			}
			successCount++
		}
	}

	totalSize, _ := h.redis.DLQSize()

	resp := DLQRetryResponse{
		Success: successCount,
		Failed:  failedCount,
		Total:   totalSize,
		Message: "Retry completed",
	}

	json.NewEncoder(w).Encode(resp)
	log.Printf("DLQ retry completed: success=%d, failed=%d", successCount, failedCount)
}

func (h *HTTPServer) handleDLQSize(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodGet {
		http.Error(w, `{"error": "method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	size, err := h.redis.DLQSize()
	if err != nil {
		log.Printf("Error getting DLQ size: %v", err)
		http.Error(w, `{"error": "failed to get DLQ size"}`, http.StatusInternalServerError)
		return
	}

	response := map[string]interface{}{
		"size": size,
	}

	json.NewEncoder(w).Encode(response)
}

func (h *HTTPServer) Stop() {
	if h.server != nil {
		h.server.Close()
		log.Println("HTTP server stopped")
	}
}
