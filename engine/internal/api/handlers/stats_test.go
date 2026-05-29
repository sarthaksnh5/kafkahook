package handlers

import (
	"encoding/json"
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

func TestStatsHandler_Get(t *testing.T) {
	tests := []struct {
		name           string
		setup          func(t *testing.T, m *mocks.MockStore)
		expectedStatus int
		assertBody     func(t *testing.T, body []byte)
	}{
		{
			name: "returns 200 with stats object",
			setup: func(t *testing.T, m *mocks.MockStore) {
				m.On("GetStats", mock.Anything).Return(&models.Stats{
					TotalDeliveries: 10,
					SuccessCount:    7,
					FailedCount:     2,
					ScheduledCount:  1,
					RetryingCount:   0,
					DeadCount:       0,
				}, nil)
			},
			expectedStatus: http.StatusOK,
			assertBody: func(t *testing.T, body []byte) {
				var stats models.Stats
				require.NoError(t, json.Unmarshal(body, &stats))
				assert.Equal(t, int64(10), stats.TotalDeliveries)
				assert.Equal(t, int64(7), stats.SuccessCount)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := new(mocks.MockStore)
			handler := NewStatsHandler(mockStore)
			tt.setup(t, mockStore)

			gin.SetMode(gin.TestMode)
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
			handler.Get(c)

			assert.Equal(t, tt.expectedStatus, w.Code)
			tt.assertBody(t, w.Body.Bytes())
			mockStore.AssertExpectations(t)
		})
	}
}
