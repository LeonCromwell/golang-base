package middleware

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"spax-rag/db"
	"time"

	"github.com/gin-gonic/gin"
	uuid "github.com/google/uuid"
)

type bodyLogWriter struct {
	gin.ResponseWriter
	body *bytes.Buffer
}

func (w bodyLogWriter) Write(b []byte) (int, error) {
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

// LogEntry represents a log entry to be processed
type LogEntry struct {
	Type      string
	RequestID string
	Data      interface{}
}

// Global channel for log entries
var logChannel = make(chan LogEntry, 1000) // Buffer size of 1000

// Start log workers
func StartLogWorkers() {
	for i := 0; i < 5; i++ { // 5 workers
		go logWorker()
	}
}

func logWorker() {
	for logEntry := range logChannel {
		switch logEntry.Type {
		case "request":
			processRequestLog(logEntry.RequestID, logEntry.Data)
		case "response":
			processResponseLog(logEntry.RequestID, logEntry.Data)
		}
	}
}

func processRequestLog(requestID string, data interface{}) {
	requestLogJSON, err := json.Marshal(data)
	if err != nil {
		log.Printf("Failed to marshal request log: %v", err)
		return
	}

	redisKey := fmt.Sprintf("request_log:%s", requestID)
	err = db.GetRedis().Set(redisKey, string(requestLogJSON), 24*time.Hour).Err()
	if err != nil {
		log.Printf("Failed to store request log in Redis: %v", err)
	}
}

func processResponseLog(requestID string, data interface{}) {
	responseLogJSON, err := json.Marshal(data)
	if err != nil {
		log.Printf("Failed to marshal response log: %v", err)
		return
	}

	redisKey := fmt.Sprintf("response_log:%s", requestID)
	err = db.GetRedis().Set(redisKey, string(responseLogJSON), 24*time.Hour).Err()
	if err != nil {
		log.Printf("Failed to store response log in Redis: %v", err)
	}
}

// RequestIDMiddleware ...
// Generate a unique ID and attach it to each request for future reference or use
func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		uuid := uuid.New()
		requestID := uuid.String()

		// Set in response header
		c.Writer.Header().Set("X-Request-Id", requestID)

		// Set in context for other middlewares to use
		c.Set("request_id", requestID)

		c.Next()
	}
}

// RequestResponseLogMiddleware with worker pool
func RequestResponseLogMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		requestIDInterface, exists := c.Get("request_id")
		if !exists {
			c.Next()
			return
		}

		requestID, ok := requestIDInterface.(string)
		if !ok {
			c.Next()
			return
		}

		// Prepare request log data
		var requestBody string
		if c.Request.Body != nil {
			bodyBytes, err := io.ReadAll(c.Request.Body)
			if err == nil {
				requestBody = string(bodyBytes)
				c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
			}
		}

		requestLogData := map[string]interface{}{
			"timestamp":   time.Now().UTC(),
			"method":      c.Request.Method,
			"url":         c.Request.URL.String(),
			"headers":     c.Request.Header,
			"body":        requestBody,
			"remote_addr": c.ClientIP(),
			"user_agent":  c.GetHeader("User-Agent"),
		}

		// Send to worker (non-blocking)
		select {
		case logChannel <- LogEntry{Type: "request", RequestID: requestID, Data: requestLogData}:
		default:
			log.Printf("Log channel full, dropping request log for ID: %s", requestID)
		}

		// Capture response
		blw := &bodyLogWriter{body: bytes.NewBufferString(""), ResponseWriter: c.Writer}
		c.Writer = blw

		start := time.Now()
		c.Next()
		duration := time.Since(start)

		// Prepare response log data
		responseLogData := map[string]interface{}{
			"timestamp":   time.Now().UTC(),
			"status_code": c.Writer.Status(),
			"headers":     c.Writer.Header(),
			"body":        blw.body.String(),
			"duration_ms": duration.Milliseconds(),
		}

		// Send to worker (non-blocking)
		select {
		case logChannel <- LogEntry{Type: "response", RequestID: requestID, Data: responseLogData}:
		default:
			log.Printf("Log channel full, dropping response log for ID: %s", requestID)
		}
	}
}
