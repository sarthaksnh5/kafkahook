package handlers

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kafkahook/engine/internal/mocks"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func setupLogsHandler(t *testing.T) (*LogsHandler, *mocks.MockStore) {
	t.Helper()
	mockStore := new(mocks.MockStore)
	return NewLogsHandler(mockStore), mockStore
}

func performLogsRequest(handler gin.HandlerFunc, method, path string, params gin.Params) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, path, nil)
	c.Params = params
	handler(c)
	return w
}

func TestLogsHandler_List(t *testing.T) {
	tests := []struct {
		name           string
		query          string
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
		assertBody     func(t *testing.T, body []byte)
	}{
		{
			name:  "returns logs with pagination envelope",
			query: "/api/v1/logs?limit=10&offset=5",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("ListDeliveryLogs", mock.Anything, store.LogFilter{
					Limit:  10,
					Offset: 5,
				}).Return([]models.DeliveryLog{
					{ID: "log-1", Topic: "webhooks", Status: models.StatusSuccess},
				}, 1, nil)
			},
			expectedStatus: http.StatusOK,
			assertBody: func(t *testing.T, body []byte) {
				var resp listLogsResponse
				require.NoError(t, json.Unmarshal(body, &resp))
				assert.Len(t, resp.Data, 1)
				assert.Equal(t, 1, resp.Total)
				assert.Equal(t, 10, resp.Limit)
				assert.Equal(t, 5, resp.Offset)
			},
		},
		{
			name:  "returns empty array when none",
			query: "/api/v1/logs",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("ListDeliveryLogs", mock.Anything, store.LogFilter{
					Limit:  20,
					Offset: 0,
				}).Return(nil, 0, nil)
			},
			expectedStatus: http.StatusOK,
			assertBody: func(t *testing.T, body []byte) {
				var resp listLogsResponse
				require.NoError(t, json.Unmarshal(body, &resp))
				assert.NotNil(t, resp.Data)
				assert.Len(t, resp.Data, 0)
				assert.Equal(t, 0, resp.Total)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, mockStore := setupLogsHandler(t)
			tt.setup(t, mockStore)

			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, tt.query, nil)
			handler.List(c)

			assert.Equal(t, tt.expectedStatus, w.Code)
			tt.assertBody(t, w.Body.Bytes())
			mockStore.AssertExpectations(t)
		})
	}
}

func TestLogsHandler_Get(t *testing.T) {
	tests := []struct {
		name           string
		id             string
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
	}{
		{
			name: "returns 200 with log",
			id:   "log-1",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetDeliveryLog", mock.Anything, "log-1").Return(&models.DeliveryLog{
					ID:     "log-1",
					Topic:  "webhooks",
					Status: models.StatusSuccess,
				}, nil)
			},
			expectedStatus: http.StatusOK,
		},
		{
			name: "returns 404 when not found",
			id:   "missing",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetDeliveryLog", mock.Anything, "missing").Return(nil, fmt.Errorf("store.GetDeliveryLog: %w", sql.ErrNoRows))
			},
			expectedStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, mockStore := setupLogsHandler(t)
			tt.setup(t, mockStore)

			w := performLogsRequest(handler.Get, http.MethodGet, "/api/v1/logs/"+tt.id, gin.Params{
				{Key: "id", Value: tt.id},
			})

			assert.Equal(t, tt.expectedStatus, w.Code)
			mockStore.AssertExpectations(t)
		})
	}
}

func TestLogsHandler_Retry(t *testing.T) {
	tests := []struct {
		name           string
		id             string
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
	}{
		{
			name: "returns 200 for failed log",
			id:   "log-failed",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetDeliveryLog", mock.Anything, "log-failed").Return(&models.DeliveryLog{
					ID:     "log-failed",
					Status: models.StatusFailed,
				}, nil)
				m.On("UpdateDeliveryLogStatus", mock.Anything, "log-failed", models.StatusRetrying).Return(nil)
			},
			expectedStatus: http.StatusOK,
		},
		{
			name: "returns 400 for non-failed log",
			id:   "log-success",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetDeliveryLog", mock.Anything, "log-success").Return(&models.DeliveryLog{
					ID:     "log-success",
					Status: models.StatusSuccess,
				}, nil)
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name: "returns 404 when not found",
			id:   "missing",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetDeliveryLog", mock.Anything, "missing").Return(nil, fmt.Errorf("store.GetDeliveryLog: %w", sql.ErrNoRows))
			},
			expectedStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, mockStore := setupLogsHandler(t)
			tt.setup(t, mockStore)

			w := performLogsRequest(handler.Retry, http.MethodPost, "/api/v1/logs/"+tt.id+"/retry", gin.Params{
				{Key: "id", Value: tt.id},
			})

			assert.Equal(t, tt.expectedStatus, w.Code)
			mockStore.AssertExpectations(t)
		})
	}
}

func TestLogsHandler_Get_ReturnsLogObject(t *testing.T) {
	handler, mockStore := setupLogsHandler(t)
	attemptedAt := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

	mockStore.On("GetDeliveryLog", mock.Anything, "log-1").Return(&models.DeliveryLog{
		ID:          "log-1",
		Topic:       "webhooks",
		Status:      models.StatusSuccess,
		AttemptedAt: attemptedAt,
	}, nil)

	w := performLogsRequest(handler.Get, http.MethodGet, "/api/v1/logs/log-1", gin.Params{
		{Key: "id", Value: "log-1"},
	})

	require.Equal(t, http.StatusOK, w.Code)
	var log models.DeliveryLog
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &log))
	assert.Equal(t, "log-1", log.ID)
}

func TestLogsHandler_List_InvalidFromTimestamp(t *testing.T) {
	handler, mockStore := setupLogsHandler(t)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/api/v1/logs?from=not-a-date", nil)
	handler.List(c)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	mockStore.AssertNotCalled(t, "ListDeliveryLogs", mock.Anything, mock.Anything)
}
