package handlers

import (
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/kafkahook/engine/internal/kafkaadmin"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store"
	"github.com/kafkahook/engine/internal/topicregistry"
)

// TopicsHandler serves topic configuration API endpoints.
type TopicsHandler struct {
	store    store.Store
	registry *topicregistry.Registry
	kafka    *kafkaadmin.Client
}

// NewTopicsHandler creates a TopicsHandler backed by the given dependencies.
func NewTopicsHandler(s store.Store, registry *topicregistry.Registry, kafka *kafkaadmin.Client) *TopicsHandler {
	return &TopicsHandler{store: s, registry: registry, kafka: kafka}
}

type createTopicRequest struct {
	TopicName            string               `json:"topic_name"`
	PartitionCount       int                  `json:"partition_count"`
	ReplicationFactor    int                  `json:"replication_factor"`
	MaxRetries           int                  `json:"max_retries"`
	RetryStrategy        models.RetryStrategy `json:"retry_strategy"`
	RetryIntervalSeconds int                  `json:"retry_interval_seconds"`
}

type updateTopicRequest struct {
	PartitionCount       *int                 `json:"partition_count"`
	MaxRetries           int                  `json:"max_retries"`
	RetryStrategy        models.RetryStrategy `json:"retry_strategy"`
	RetryIntervalSeconds int                  `json:"retry_interval_seconds"`
}

type syncTopicsResponse struct {
	Imported int `json:"imported"`
	Updated  int `json:"updated"`
}

// List handles GET /api/v1/topics.
func (h *TopicsHandler) List(c *gin.Context) {
	configs, err := h.store.ListTopicConfigs(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to list topic configs"})
		return
	}

	if configs == nil {
		configs = []models.TopicConfig{}
	}

	c.JSON(http.StatusOK, configs)
}

// Create handles POST /api/v1/topics.
func (h *TopicsHandler) Create(c *gin.Context) {
	var req createTopicRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	if err := validateTopicInput(req.TopicName, req.PartitionCount, req.ReplicationFactor, req.MaxRetries, req.RetryStrategy, req.RetryIntervalSeconds); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	now := time.Now().UTC()
	cfg := &models.TopicConfig{
		ID:                   uuid.NewString(),
		TopicName:            strings.TrimSpace(req.TopicName),
		PartitionCount:       req.PartitionCount,
		ReplicationFactor:    req.ReplicationFactor,
		KafkaStatus:          models.KafkaStatusPending,
		MaxRetries:           req.MaxRetries,
		RetryStrategy:        req.RetryStrategy,
		RetryIntervalSeconds: req.RetryIntervalSeconds,
		CreatedAt:            now,
		UpdatedAt:            now,
	}

	if err := h.registry.CreateTopic(c.Request.Context(), cfg); err != nil {
		if errors.Is(err, topicregistry.ErrTopicExists) {
			c.JSON(http.StatusConflict, gin.H{"error": "kafka topic already exists; use sync to import or delete the Kafka topic first"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	created, err := h.store.GetTopicConfig(c.Request.Context(), cfg.ID)
	if err != nil {
		c.JSON(http.StatusCreated, cfg)
		return
	}
	c.JSON(http.StatusCreated, created)
}

// Update handles PUT /api/v1/topics/:id.
func (h *TopicsHandler) Update(c *gin.Context) {
	id := c.Param("id")
	existing, err := h.store.GetTopicConfig(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to get topic config"})
		return
	}

	var req updateTopicRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	if err := validateRetryInput(req.MaxRetries, req.RetryStrategy, req.RetryIntervalSeconds); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.PartitionCount != nil {
		if *req.PartitionCount <= existing.PartitionCount {
			c.JSON(http.StatusBadRequest, gin.H{"error": "partition_count can only be increased; delete and recreate to reduce partitions"})
			return
		}
		if *req.PartitionCount > 100 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "partition_count must be between 1 and 100"})
			return
		}
		if err := h.registry.UpdatePartitions(c.Request.Context(), id, *req.PartitionCount); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		existing, err = h.store.GetTopicConfig(c.Request.Context(), id)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to reload topic config"})
			return
		}
	}

	cfg := &models.TopicConfig{
		ID:                   id,
		TopicName:            existing.TopicName,
		PartitionCount:       existing.PartitionCount,
		ReplicationFactor:    existing.ReplicationFactor,
		KafkaStatus:          existing.KafkaStatus,
		MaxRetries:           req.MaxRetries,
		RetryStrategy:        req.RetryStrategy,
		RetryIntervalSeconds: req.RetryIntervalSeconds,
		CreatedAt:            existing.CreatedAt,
		UpdatedAt:            time.Now().UTC(),
	}

	if err := h.store.UpdateTopicConfig(c.Request.Context(), cfg); err != nil {
		if strings.Contains(err.Error(), "not found") {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to update topic config"})
		return
	}

	c.JSON(http.StatusOK, cfg)
}

// Delete handles DELETE /api/v1/topics/:id.
func (h *TopicsHandler) Delete(c *gin.Context) {
	if err := h.registry.DeleteTopic(c.Request.Context(), c.Param("id")); err != nil {
		if strings.Contains(err.Error(), "not found") {
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.AbortWithStatus(http.StatusNoContent)
}

// Sync handles POST /api/v1/topics/sync.
func (h *TopicsHandler) Sync(c *gin.Context) {
	result, err := h.registry.SyncFromKafka(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, syncTopicsResponse{Imported: result.Imported, Updated: result.Updated})
}

func validateTopicInput(topicName string, partitionCount, replicationFactor, maxRetries int, strategy models.RetryStrategy, intervalSeconds int) error {
	if strings.TrimSpace(topicName) == "" {
		return errors.New("topic_name is required")
	}
	if partitionCount < 1 || partitionCount > 100 {
		return errors.New("partition_count must be between 1 and 100")
	}
	if replicationFactor < 1 {
		return errors.New("replication_factor must be >= 1")
	}
	return validateRetryInput(maxRetries, strategy, intervalSeconds)
}

func validateRetryInput(maxRetries int, strategy models.RetryStrategy, intervalSeconds int) error {
	if maxRetries < 0 {
		return errors.New("max_retries must be >= 0")
	}
	if strategy != models.RetryExponential && strategy != models.RetryFixed {
		return errors.New("retry_strategy must be exponential or fixed")
	}
	if intervalSeconds < 1 {
		return errors.New("retry_interval_seconds must be >= 1")
	}
	return nil
}
