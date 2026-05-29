package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/store"
)

// StatsHandler serves delivery statistics API endpoints.
type StatsHandler struct {
	store store.Store
}

// NewStatsHandler creates a StatsHandler backed by the given store.
func NewStatsHandler(s store.Store) *StatsHandler {
	return &StatsHandler{store: s}
}

// Get handles GET /api/v1/stats.
func (h *StatsHandler) Get(c *gin.Context) {
	stats, err := h.store.GetStats(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to get stats"})
		return
	}

	c.JSON(http.StatusOK, stats)
}
