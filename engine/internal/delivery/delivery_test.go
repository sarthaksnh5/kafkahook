package delivery

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kafkahook/engine/internal/mocks"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/scheduler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type mockRetryScheduler struct {
	mock.Mock
}

func (m *mockRetryScheduler) Schedule(ctx context.Context, msg scheduler.ScheduledMessage) error {
	args := m.Called(ctx, msg)
	return args.Error(0)
}

func TestDeliver_SuccessfulPost_Returns200(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns success for 200 response"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ok")
			}))
			t.Cleanup(server.Close)

			mockStore := new(mocks.MockStore)
			mockStore.On("InsertDeliveryLog", mock.Anything, mock.AnythingOfType("*models.DeliveryLog")).Return(nil)

			worker := NewWorker(mockStore, nil, zap.NewNop())
			worker.client = server.Client()

			msg := models.WebhookMessage{
				URL:     server.URL,
				Method:  http.MethodPost,
				Payload: map[string]any{"event": "test"},
			}

			log, err := worker.Deliver(context.Background(), "webhooks", "msg-1", msg, 1)
			require.NoError(t, err)
			assert.Equal(t, models.StatusSuccess, log.Status)
			mockStore.AssertExpectations(t)
		})
	}
}

func TestDeliver_FiltersPayloadFields(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "filters payload fields"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var received string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				received = string(body)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			mockStore := new(mocks.MockStore)
			mockStore.On("InsertDeliveryLog", mock.Anything, mock.MatchedBy(func(log *models.DeliveryLog) bool {
				_, hasSecret := log.PayloadSent["secret"]
				return log.PayloadSent["event"] == "test" && !hasSecret
			})).Return(nil)

			worker := NewWorker(mockStore, nil, zap.NewNop())
			worker.client = server.Client()

			msg := models.WebhookMessage{
				URL:     server.URL,
				Method:  http.MethodPost,
				Payload: map[string]any{"event": "test", "secret": "hidden"},
				Fields:  []string{"event"},
			}

			_, err := worker.Deliver(context.Background(), "webhooks", "msg-1", msg, 1)
			require.NoError(t, err)
			assert.Contains(t, received, `"event":"test"`)
			assert.NotContains(t, received, "hidden")
		})
	}
}

func TestDeliver_SetsCorrectHeaders(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "sets custom and default headers"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "custom", r.Header.Get("X-Custom"))
				assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			mockStore := new(mocks.MockStore)
			mockStore.On("InsertDeliveryLog", mock.Anything, mock.Anything).Return(nil)

			worker := NewWorker(mockStore, nil, zap.NewNop())
			worker.client = server.Client()

			msg := models.WebhookMessage{
				URL:     server.URL,
				Method:  http.MethodPost,
				Headers: map[string]string{"X-Custom": "custom"},
				Payload: map[string]any{"a": 1},
			}

			_, err := worker.Deliver(context.Background(), "webhooks", "msg-1", msg, 1)
			require.NoError(t, err)
		})
	}
}

func TestDeliver_HandlesNon2xxAsFailure(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "marks non-2xx as failure"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(server.Close)

			mockStore := new(mocks.MockStore)
			mockStore.On("InsertDeliveryLog", mock.Anything, mock.MatchedBy(func(log *models.DeliveryLog) bool {
				return log.Status == models.StatusFailed
			})).Return(nil)

			worker := NewWorker(mockStore, nil, zap.NewNop())
			worker.client = server.Client()

			msg := models.WebhookMessage{URL: server.URL, Method: http.MethodPost}
			_, err := worker.Deliver(context.Background(), "webhooks", "msg-1", msg, 1)
			require.Error(t, err)
		})
	}
}

func TestDeliver_HandlesTimeoutError(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "handles timeout as failure"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(200 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			mockStore := new(mocks.MockStore)
			mockStore.On("InsertDeliveryLog", mock.Anything, mock.MatchedBy(func(log *models.DeliveryLog) bool {
				return log.Status == models.StatusFailed
			})).Return(nil)

			worker := NewWorker(mockStore, nil, zap.NewNop())
			worker.client = &http.Client{Timeout: 50 * time.Millisecond}

			msg := models.WebhookMessage{URL: server.URL, Method: http.MethodPost}
			_, err := worker.Deliver(context.Background(), "webhooks", "msg-1", msg, 1)
			require.Error(t, err)
		})
	}
}

func TestFilterPayload_ReturnsSubset(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns subset of keys"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := filterPayload(map[string]any{"a": 1, "b": 2}, []string{"a"})
			assert.Equal(t, map[string]any{"a": 1}, result)
		})
	}
}

func TestFilterPayload_ReturnsAllWhenFieldsEmpty(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns all when fields empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := map[string]any{"a": 1}
			result := filterPayload(payload, nil)
			assert.Equal(t, payload, result)
		})
	}
}

func TestFilterPayload_SkipsMissingKeys(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "skips missing keys"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := filterPayload(map[string]any{"a": 1}, []string{"a", "missing"})
			assert.Equal(t, map[string]any{"a": 1}, result)
		})
	}
}

func TestWorker_Run_StopsOnContextCancellation(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns error when context is cancelled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worker := NewWorker(nil, nil, zap.NewNop())
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			ch := make(chan DeliveryMessage)
			err := worker.Run(ctx, ch)
			assert.Error(t, err)
		})
	}
}
