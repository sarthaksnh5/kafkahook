package handlers

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store"
)

// LogsHandler serves delivery log API endpoints.
type LogsHandler struct {
	store store.Store
}

// NewLogsHandler creates a LogsHandler backed by the given store.
func NewLogsHandler(s store.Store) *LogsHandler {
	return &LogsHandler{store: s}
}

type listLogsResponse struct {
	Data   []models.DeliveryLog `json:"data"`
	Total  int                  `json:"total"`
	Limit  int                  `json:"limit"`
	Offset int                  `json:"offset"`
}

// List handles GET /api/v1/logs.
func (h *LogsHandler) List(c *gin.Context) {
	limit := 20
	if limitStr := c.Query("limit"); limitStr != "" {
		parsed, err := strconv.Atoi(limitStr)
		if err != nil || parsed < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		limit = parsed
	}
	if limit > 100 {
		limit = 100
	}

	offset := 0
	if offsetStr := c.Query("offset"); offsetStr != "" {
		parsed, err := strconv.Atoi(offsetStr)
		if err != nil || parsed < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid offset"})
			return
		}
		offset = parsed
	}

	filter := store.LogFilter{
		Topic:  c.Query("topic"),
		Limit:  limit,
		Offset: offset,
	}

	if statusStr := c.Query("status"); statusStr != "" {
		status := models.DeliveryStatus(statusStr)
		filter.Status = &status
	}

	if fromStr := c.Query("from"); fromStr != "" {
		from, err := time.Parse(time.RFC3339, fromStr)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid from format, use RFC3339"})
			return
		}
		filter.Since = &from
	}

	if toStr := c.Query("to"); toStr != "" {
		to, err := time.Parse(time.RFC3339, toStr)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid to format, use RFC3339"})
			return
		}
		filter.Until = &to
	}

	logs, total, err := h.store.ListDeliveryLogs(c.Request.Context(), filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to list delivery logs"})
		return
	}

	if logs == nil {
		logs = []models.DeliveryLog{}
	}

	c.JSON(http.StatusOK, listLogsResponse{
		Data:   logs,
		Total:  total,
		Limit:  limit,
		Offset: offset,
	})
}

// Get handles GET /api/v1/logs/:id.
func (h *LogsHandler) Get(c *gin.Context) {
	log, err := h.store.GetDeliveryLog(c.Request.Context(), c.Param("id"))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to get delivery log"})
		return
	}

	c.JSON(http.StatusOK, log)
}

// Retry handles POST /api/v1/logs/:id/retry.
func (h *LogsHandler) Retry(c *gin.Context) {
	id := c.Param("id")
	log, err := h.store.GetDeliveryLog(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to get delivery log"})
		return
	}

	if log.Status != models.StatusFailed && log.Status != models.StatusDead {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only failed or dead logs can be retried"})
		return
	}

	if err := h.store.UpdateDeliveryLogStatus(c.Request.Context(), id, models.StatusRetrying); err != nil {
		if strings.Contains(err.Error(), "not found") {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to queue retry"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "retry queued"})
}
