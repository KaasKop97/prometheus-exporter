package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/mailcow/prometheus-exporter/lib/mailcowApi"
)

type providerTestCase struct {
	name     string
	provider Provider
}

func providerTestCases() []providerTestCase {
	return []providerTestCase{
		{name: "mailq", provider: Mailq{}},
		{name: "mailbox", provider: Mailbox{}},
		{name: "quarantine", provider: Quarantine{}},
		{name: "container", provider: Container{}},
		{name: "rspamd", provider: Rspamd{}},
		{name: "domain", provider: Domain{}},
	}
}

func newProviderTestClient(t *testing.T, handler http.HandlerFunc) mailcowApi.MailcowApiClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}
	api := mailcowApi.NewMailcowApiClient(serverURL.Scheme, serverURL.Host, "test-key")
	api.HTTPClient = server.Client()
	return api
}

func requireCollectionError(t *testing.T, p Provider, api mailcowApi.MailcowApiClient) {
	t.Helper()
	collectors, err := p.Provide(context.Background(), api)
	if err == nil {
		t.Fatal("expected collection error")
	}
	if len(collectors) != 0 {
		t.Fatalf("expected no collectors after failed collection, got %d", len(collectors))
	}
}

func TestProvidersReturnNoCollectorsOnAPIError(t *testing.T) {
	api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})

	for _, tt := range providerTestCases() {
		t.Run(tt.name, func(t *testing.T) {
			requireCollectionError(t, tt.provider, api)
		})
	}
}

func TestProvidersReturnNoCollectorsOnNullResponse(t *testing.T) {
	api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("null"))
	})

	for _, tt := range providerTestCases() {
		t.Run(tt.name, func(t *testing.T) {
			requireCollectionError(t, tt.provider, api)
		})
	}
}

func TestRspamdRejectsEmptyStats(t *testing.T) {
	api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("{}"))
	})

	requireCollectionError(t, Rspamd{}, api)
}

func TestRspamdProvidesCollectorsForStats(t *testing.T) {
	api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"scanned":12,"actions":{"reject":2},"fuzzy_hashes":{}}`))
	})

	collectors, err := (Rspamd{}).Provide(context.Background(), api)
	if err != nil {
		t.Fatalf("expected successful collection, got %v", err)
	}
	if len(collectors) == 0 {
		t.Fatal("expected Rspamd collectors")
	}
}
