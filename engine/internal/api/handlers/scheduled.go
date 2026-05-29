package handlers

import (
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/scheduler"
)

// ScheduledHandler serves scheduled message API endpoints.
type ScheduledHandler struct {
	scheduler *scheduler.Scheduler
}

// NewScheduledHandler creates a ScheduledHandler backed by the given scheduler.
func NewScheduledHandler(s *scheduler.Scheduler) *ScheduledHandler {
	return &ScheduledHandler{scheduler: s}
}

type listScheduledResponse struct {
	Data  []scheduler.ScheduledMessage `json:"data"`
	Total int                          `json:"total"`
}

// List handles GET /api/v1/scheduled.
func (h *ScheduledHandler) List(c *gin.Context) {
	messages, err := h.scheduler.List(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to list scheduled messages"})
		return
	}

	if messages == nil {
		messages = []scheduler.ScheduledMessage{}
	}

	c.JSON(http.StatusOK, listScheduledResponse{
		Data:  messages,
		Total: len(messages),
	})
}

// Cancel handles DELETE /api/v1/scheduled/:id.
func (h *ScheduledHandler) Cancel(c *gin.Context) {
	if err := h.scheduler.Cancel(c.Request.Context(), c.Param("id")); err != nil {
		if errors.Is(err, scheduler.ErrNotFound) || strings.Contains(err.Error(), "not found") {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to cancel scheduled message"})
		return
	}

	c.AbortWithStatus(http.StatusNoContent)
}
