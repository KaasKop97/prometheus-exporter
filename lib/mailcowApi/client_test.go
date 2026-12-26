package mailcowApi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func newTestAPIClient(t *testing.T, server *httptest.Server) MailcowApiClient {
	t.Helper()
	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}

	api := NewMailcowApiClient(serverURL.Scheme, serverURL.Host, "test-key")
	api.HTTPClient = server.Client()
	return api
}

func TestNewMailcowApiClientSetsHTTPTimeout(t *testing.T) {
	api := NewMailcowApiClient("https", "mailcow.example", "key")
	if api.HTTPClient == nil {
		t.Fatal("expected an HTTP client")
	}
	if api.HTTPClient.Timeout != DefaultHTTPTimeout {
		t.Fatalf("expected timeout %s, got %s", DefaultHTTPTimeout, api.HTTPClient.Timeout)
	}
}

func TestGetSuccess(t *testing.T) {
	const endpoint = "api/v1/test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("expected GET, got %s", r.Method)
		}
		if key := r.Header.Get("X-Api-Key"); key != "test-key" {
			t.Errorf("expected API key header, got %q", key)
		}
		_, _ = w.Write([]byte(`{"value":42}`))
	}))
	defer server.Close()

	api := newTestAPIClient(t, server)
	var target struct {
		Value int `json:"value"`
	}
	if err := api.Get(context.Background(), endpoint, &target); err != nil {
		t.Fatalf("Get returned an error: %v", err)
	}
	if target.Value != 42 {
		t.Fatalf("expected decoded value 42, got %d", target.Value)
	}
	if !api.Success[endpoint].Value {
		t.Fatal("expected endpoint to be marked successful")
	}
}

func TestGetHonorsHTTPTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer server.Close()

	api := newTestAPIClient(t, server)
	api.HTTPClient.Timeout = 20 * time.Millisecond
	var target map[string]interface{}
	err := api.Get(context.Background(), "api/v1/slow", &target)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline error, got %v", err)
	}
	if api.Success["api/v1/slow"].Value {
		t.Fatal("expected endpoint to be marked unsuccessful")
	}
}

func TestGetHonorsContextCancellation(t *testing.T) {
	requestStarted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer server.Close()

	api := newTestAPIClient(t, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		var target map[string]interface{}
		errCh <- api.Get(ctx, "api/v1/cancel", &target)
	}()

	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the test request")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("request did not stop after context cancellation")
	}
}
