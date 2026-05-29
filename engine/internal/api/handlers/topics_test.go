package handlers

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/mocks"
	"github.com/kafkahook/engine/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func setupTopicsHandler(t *testing.T) (*TopicsHandler, *mocks.MockStore) {
	t.Helper()
	mockStore := new(mocks.MockStore)
	return NewTopicsHandler(mockStore, nil, nil), mockStore
}

func performTopicsRequest(handler gin.HandlerFunc, method, path string, body []byte, params gin.Params) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, path, bytes.NewReader(body))
	if body != nil {
		c.Request.Header.Set("Content-Type", "application/json")
	}
	c.Params = params
	handler(c)
	return w
}

func TestTopicsHandler_List(t *testing.T) {
	tests := []struct {
		name           string
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
		assertBody     func(t *testing.T, body []byte)
	}{
		{
			name: "returns array",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("ListTopicConfigs", mock.Anything).Return([]models.TopicConfig{
					{ID: "topic-1", TopicName: "orders", PartitionCount: 3},
				}, nil)
			},
			expectedStatus: http.StatusOK,
			assertBody: func(t *testing.T, body []byte) {
				var configs []models.TopicConfig
				require.NoError(t, json.Unmarshal(body, &configs))
				assert.Len(t, configs, 1)
			},
		},
		{
			name: "returns empty array when none",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("ListTopicConfigs", mock.Anything).Return(nil, nil)
			},
			expectedStatus: http.StatusOK,
			assertBody: func(t *testing.T, body []byte) {
				var configs []models.TopicConfig
				require.NoError(t, json.Unmarshal(body, &configs))
				assert.NotNil(t, configs)
				assert.Len(t, configs, 0)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, mockStore := setupTopicsHandler(t)
			tt.setup(t, mockStore)

			w := performTopicsRequest(handler.List, http.MethodGet, "/api/v1/topics", nil, nil)
			assert.Equal(t, tt.expectedStatus, w.Code)
			tt.assertBody(t, w.Body.Bytes())
			mockStore.AssertExpectations(t)
		})
	}
}

func TestTopicsHandler_Create_Validation(t *testing.T) {
	tests := []struct {
		name           string
		body           []byte
		expectedStatus int
	}{
		{
			name: "returns 400 for missing topic_name",
			body: []byte(`{
				"topic_name": "",
				"partition_count": 3,
				"replication_factor": 1,
				"max_retries": 3,
				"retry_strategy": "exponential",
				"retry_interval_seconds": 60
			}`),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name: "returns 400 for invalid partition_count",
			body: []byte(`{
				"topic_name": "orders",
				"partition_count": 0,
				"replication_factor": 1,
				"max_retries": 3,
				"retry_strategy": "exponential",
				"retry_interval_seconds": 60
			}`),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name: "returns 400 for invalid retry_strategy",
			body: []byte(`{
				"topic_name": "orders",
				"partition_count": 3,
				"replication_factor": 1,
				"max_retries": 3,
				"retry_strategy": "linear",
				"retry_interval_seconds": 60
			}`),
			expectedStatus: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := setupTopicsHandler(t)
			w := performTopicsRequest(handler.Create, http.MethodPost, "/api/v1/topics", tt.body, nil)
			assert.Equal(t, tt.expectedStatus, w.Code)
		})
	}
}

func TestTopicsHandler_Update(t *testing.T) {
	validBody := []byte(`{
		"max_retries": 5,
		"retry_strategy": "fixed",
		"retry_interval_seconds": 30
	}`)

	tests := []struct {
		name           string
		id             string
		body           []byte
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
	}{
		{
			name: "returns 200",
			id:   "topic-1",
			body: validBody,
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetTopicConfig", mock.Anything, "topic-1").Return(&models.TopicConfig{
					ID:                "topic-1",
					TopicName:         "orders",
					PartitionCount:    3,
					ReplicationFactor: 1,
					KafkaStatus:       models.KafkaStatusActive,
				}, nil)
				m.On("UpdateTopicConfig", mock.Anything, mock.AnythingOfType("*models.TopicConfig")).Return(nil)
			},
			expectedStatus: http.StatusOK,
		},
		{
			name: "returns 404 when not found",
			id:   "missing",
			body: validBody,
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetTopicConfig", mock.Anything, "missing").Return(nil, fmt.Errorf("store.GetTopicConfig: %w", sql.ErrNoRows))
			},
			expectedStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, mockStore := setupTopicsHandler(t)
			tt.setup(t, mockStore)

			w := performTopicsRequest(handler.Update, http.MethodPut, "/api/v1/topics/"+tt.id, tt.body, gin.Params{
				{Key: "id", Value: tt.id},
			})
			assert.Equal(t, tt.expectedStatus, w.Code)
			mockStore.AssertExpectations(t)
		})
	}
}
