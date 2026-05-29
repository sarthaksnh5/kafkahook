package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/api/handlers"
	"github.com/kafkahook/engine/internal/kafkaadmin"
	"github.com/kafkahook/engine/internal/scheduler"
	"github.com/kafkahook/engine/internal/store"
	"github.com/kafkahook/engine/internal/topicregistry"
)

// NewRouter builds the Gin router with all KafkaHook API routes registered.
func NewRouter(s store.Store, sched *scheduler.Scheduler, registry *topicregistry.Registry, kafka *kafkaadmin.Client, allowedOrigins []string) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(corsMiddleware(allowedOrigins))

	logsHandler := handlers.NewLogsHandler(s)
	scheduledHandler := handlers.NewScheduledHandler(sched)
	topicsHandler := handlers.NewTopicsHandler(s, registry, kafka)
	statsHandler := handlers.NewStatsHandler(s)

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	v1 := r.Group("/api/v1")
	{
		v1.GET("/logs", logsHandler.List)
		v1.GET("/logs/:id", logsHandler.Get)
		v1.POST("/logs/:id/retry", logsHandler.Retry)

		v1.GET("/scheduled", scheduledHandler.List)
		v1.DELETE("/scheduled/:id", scheduledHandler.Cancel)

		v1.GET("/topics", topicsHandler.List)
		v1.POST("/topics", topicsHandler.Create)
		v1.POST("/topics/sync", topicsHandler.Sync)
		v1.PUT("/topics/:id", topicsHandler.Update)
		v1.DELETE("/topics/:id", topicsHandler.Delete)

		v1.GET("/stats", statsHandler.Get)
	}

	return r
}
