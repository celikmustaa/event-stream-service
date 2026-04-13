package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/celikmustaa/event-stream-service/internal/model"
)

type mockService struct {
	IngestBatchFunc func(ctx context.Context, batch []model.IngestedEvent) error
}

func (m *mockService) IngestBatch(ctx context.Context, batch []model.IngestedEvent) error {
	if m.IngestBatchFunc != nil {
		return m.IngestBatchFunc(ctx, batch)
	}
	return nil
}

func TestHandler_ServeHTTP_TableDriven(t *testing.T) {
	validPayload := `[{"match_id":"match-1","timestamp":1000,"payload":null}]`
	largeString := strings.Repeat("a", 1*1024*1024)
	largePayload := `[{"payload":"` + largeString + `"}]`

	testCases := []struct {
		name           string
		method         string
		body           string
		isGzipped      bool
		expectedStatus int
		expectedBody   string
		expectSvcCall  bool
	}{
		{
			name:           "valid json batch",
			method:         http.MethodPost,
			body:           validPayload,
			isGzipped:      false,
			expectedStatus: http.StatusAccepted,
			expectedBody:   "Accepted 1 events",
			expectSvcCall:  true,
		},
		{
			name:           "valid gzipped batch",
			method:         http.MethodPost,
			body:           validPayload,
			isGzipped:      true,
			expectedStatus: http.StatusAccepted,
			expectedBody:   "Accepted 1 events",
			expectSvcCall:  true,
		},
		{
			name:           "invalid json",
			method:         http.MethodPost,
			body:           `{invalid-json}`,
			isGzipped:      false,
			expectedStatus: http.StatusBadRequest,
			expectedBody:   "Failed to decode JSON body",
			expectSvcCall:  false,
		},
		{
			name:           "invalid gzipped body",
			method:         http.MethodPost,
			body:           "this is not a valid gzipped stream",
			isGzipped:      true,
			expectedStatus: http.StatusBadRequest,
			expectedBody:   "Failed to decode GZIP-compressed JSON body",
			expectSvcCall:  false,
		},
		{
			name:           "payload too large",
			method:         http.MethodPost,
			body:           largePayload,
			isGzipped:      false,
			expectedStatus: http.StatusRequestEntityTooLarge,
			expectedBody:   "Payload exceeds 1MB limit",
			expectSvcCall:  false,
		},
		{
			name:           "method not allowed",
			method:         http.MethodGet,
			body:           "",
			isGzipped:      false,
			expectedStatus: http.StatusMethodNotAllowed,
			expectedBody:   "Method not allowed",
			expectSvcCall:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockSvc := &mockService{}
			handler := NewHandler(mockSvc)
			wasCalled := false
			mockSvc.IngestBatchFunc = func(ctx context.Context, batch []model.IngestedEvent) error {
				wasCalled = true
				return nil
			}

			var reqBody io.Reader
			if tc.isGzipped {
				// For the GZIP test, we must use a valid GZIP stream, even if the
				// underlying data is not valid JSON. Here we just gzip the body.
				var gzippedBody bytes.Buffer
				gw := gzip.NewWriter(&gzippedBody)
				gw.Write([]byte(tc.body))
				gw.Close()
				reqBody = &gzippedBody
			} else {
				reqBody = strings.NewReader(tc.body)
			}

			req := httptest.NewRequest(tc.method, "/ingest", reqBody)
			if tc.isGzipped {
				req.Header.Set("Content-Encoding", "gzip")
			}
			rr := httptest.NewRecorder()

			handler.ServeHTTP(rr, req)

			if rr.Code != tc.expectedStatus {
				t.Errorf("expected status %d, got %d", tc.expectedStatus, rr.Code)
			}

			if tc.expectedBody != "" && !strings.Contains(rr.Body.String(), tc.expectedBody) {
				t.Errorf("expected body to contain %q, got %q", tc.expectedBody, rr.Body.String())
			}

			if tc.expectSvcCall != wasCalled {
				t.Errorf("expected service call to be %t, but was %t", tc.expectSvcCall, wasCalled)
			}
		})
	}
}
