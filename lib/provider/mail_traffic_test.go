package provider

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/mailcow/prometheus-exporter/lib/mailcowApi"
	"github.com/prometheus/client_golang/prometheus"
)

func mailTrafficFixture() []mailLogEntry {
	return []mailLogEntry{
		{
			Time:    "1798279330",
			Program: "postfix/qmgr",
			Message: "INCOMEQ001: from=<sender@example.org>, size=100, nrcpt=1 (queue active)",
		},
		{
			Time:    "1798279330",
			Program: "postfix/smtpd",
			Message: "INCOMEQ001: client=mail.example.net[192.0.2.1]",
		},
		{
			Time:    "1798279331",
			Program: "postfix/lmtp",
			Message: "INCOMEQ001: to=<user@example.org>, relay=dovecot[192.0.2.2]:24, status=sent (250 Saved)",
		},
		{
			Time:    "1798279331",
			Program: "postfix/qmgr",
			Message: "INCOMEQ001: removed",
		},
		{
			Time:    "1798279681",
			Program: "postfix/qmgr",
			Message: "OUTGOINGQ01: from=<sender@example.org>, size=645, nrcpt=1 (queue active)",
		},
		{
			Time:    "1798279681",
			Program: "postfix/smtps/smtpd",
			Message: "OUTGOINGQ01: client=mail.example.net[192.0.2.3], sasl_method=PLAIN, sasl_username=user@example.org",
		},
		{
			Time:    "1798279685",
			Program: "enforced-tls-smtp/smtp",
			Message: "OUTGOINGQ01: to=<user@example.net>, relay=mail.example.net[192.0.2.4]:2525, status=sent (250 OK)",
		},
		{
			Time:    "1798279685",
			Program: "postfix/qmgr",
			Message: "OUTGOINGQ01: removed",
		},
	}
}

func newMailTrafficTestClient(t *testing.T, entries []mailLogEntry) mailcowApi.MailcowApiClient {
	t.Helper()
	return newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/get/logs/postfix" {
			t.Errorf("unexpected API path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(entries); err != nil {
			t.Errorf("encode log response: %v", err)
		}
	})
}

func mailTrafficCounterValue(t *testing.T, collectors []prometheus.Collector, direction string) float64 {
	t.Helper()
	registry := prometheus.NewRegistry()
	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			t.Fatalf("register collector: %v", err)
		}
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "mailcow_smtp_messages_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "direction" && label.GetValue() == direction && metric.Counter != nil {
					return metric.Counter.GetValue()
				}
			}
		}
	}
	t.Fatalf("metric mailcow_smtp_messages_total with direction %q not found", direction)
	return 0
}

func TestMailTrafficCountsAndDeduplicates(t *testing.T) {
	api := newMailTrafficTestClient(t, mailTrafficFixture())
	mailTraffic := NewMailTraffic(filepath.Join(t.TempDir(), "state.json"))

	for scrape := 0; scrape < 2; scrape++ {
		collectors, err := mailTraffic.Provide(context.Background(), api)
		if err != nil {
			t.Fatalf("scrape %d returned an error: %v", scrape, err)
		}
		if got := mailTrafficCounterValue(t, collectors, mailDirectionIncoming); got != 1 {
			t.Fatalf("scrape %d: expected incoming count 1, got %v", scrape, got)
		}
		if got := mailTrafficCounterValue(t, collectors, mailDirectionOutgoing); got != 1 {
			t.Fatalf("scrape %d: expected outgoing count 1, got %v", scrape, got)
		}
	}
}

func TestMailTrafficStateSurvivesRestart(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state.json")
	first := NewMailTraffic(stateFile)
	apiWithEntries := newMailTrafficTestClient(t, mailTrafficFixture())
	if _, err := first.Provide(context.Background(), apiWithEntries); err != nil {
		t.Fatalf("first provider collection: %v", err)
	}

	// A new provider instance must load the persisted counters. An empty log
	// response proves that the values came from state, not this response.
	second := NewMailTraffic(stateFile)
	apiWithoutEntries := newMailTrafficTestClient(t, []mailLogEntry{})
	collectors, err := second.Provide(context.Background(), apiWithoutEntries)
	if err != nil {
		t.Fatalf("second provider collection: %v", err)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionIncoming); got != 1 {
		t.Fatalf("expected persisted incoming count 1, got %v", got)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionOutgoing); got != 1 {
		t.Fatalf("expected persisted outgoing count 1, got %v", got)
	}

	// Replaying the original logs after a restart must not increment them again.
	collectors, err = second.Provide(context.Background(), apiWithEntries)
	if err != nil {
		t.Fatalf("replayed collection: %v", err)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionIncoming); got != 1 {
		t.Fatalf("expected replayed incoming count 1, got %v", got)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionOutgoing); got != 1 {
		t.Fatalf("expected replayed outgoing count 1, got %v", got)
	}

	// A genuinely new event after the restart must increment the persisted
	// counter rather than resetting it.
	newEntries := append(mailTrafficFixture(), mailLogEntry{
		Time:    "1798279700",
		Program: "postfix/smtpd",
		Message: "NEWINQ001: client=mail.example.net[192.0.2.5]",
	})
	apiWithNewEntry := newMailTrafficTestClient(t, newEntries)
	collectors, err = second.Provide(context.Background(), apiWithNewEntry)
	if err != nil {
		t.Fatalf("new event collection: %v", err)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionIncoming); got != 2 {
		t.Fatalf("expected incoming count 2 after new event, got %v", got)
	}
	if got := mailTrafficCounterValue(t, collectors, mailDirectionOutgoing); got != 1 {
		t.Fatalf("expected outgoing count 1 after new event, got %v", got)
	}
}

func TestMailTrafficResponseHandling(t *testing.T) {
	t.Run("empty object", func(t *testing.T) {
		api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("{}"))
		})
		mailTraffic := NewMailTraffic(filepath.Join(t.TempDir(), "state.json"))
		collectors, err := mailTraffic.Provide(context.Background(), api)
		if err != nil {
			t.Fatalf("empty object returned an error: %v", err)
		}
		if got := mailTrafficCounterValue(t, collectors, mailDirectionIncoming); got != 0 {
			t.Fatalf("expected zero incoming count, got %v", got)
		}
	})

	t.Run("null", func(t *testing.T) {
		api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("null"))
		})
		mailTraffic := NewMailTraffic(filepath.Join(t.TempDir(), "state.json"))
		collectors, err := mailTraffic.Provide(context.Background(), api)
		if err == nil {
			t.Fatal("expected null response to fail")
		}
		if len(collectors) != 0 {
			t.Fatalf("expected no collectors after null response, got %d", len(collectors))
		}
	})
}

func TestMailTrafficAPIError(t *testing.T) {
	api := newProviderTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mailTraffic := NewMailTraffic(filepath.Join(t.TempDir(), "state.json"))
	collectors, err := mailTraffic.Provide(context.Background(), api)
	if err == nil {
		t.Fatal("expected API error")
	}
	if len(collectors) != 0 {
		t.Fatalf("expected no collectors after API error, got %d", len(collectors))
	}
}

func TestMailTrafficRejectsInvalidSubmissionTimestamp(t *testing.T) {
	entries := []mailLogEntry{
		{
			Time:    "not-a-timestamp",
			Program: "postfix/smtpd",
			Message: "BADQ00001: client=mail.example.net[192.0.2.1]",
		},
	}
	api := newMailTrafficTestClient(t, entries)
	mailTraffic := NewMailTraffic(filepath.Join(t.TempDir(), "state.json"))
	collectors, err := mailTraffic.Provide(context.Background(), api)
	if err == nil {
		t.Fatal("expected invalid timestamp to fail")
	}
	if len(collectors) != 0 {
		t.Fatalf("expected no collectors after parse failure, got %d", len(collectors))
	}
}

func TestMailTrafficProviderConfiguration(t *testing.T) {
	if _, err := GetProviders([]string{"MailTraffic"}); err == nil {
		t.Fatal("expected MailTraffic without a state file to fail")
	}

	stateFile := filepath.Join(t.TempDir(), "state.json")
	selected, err := GetProviders([]string{"MailTraffic"}, Options{MailTrafficStateFile: stateFile})
	if err != nil {
		t.Fatalf("configure MailTraffic: %v", err)
	}
	if len(selected) != 1 || selected[0].Name() != "MailTraffic" {
		t.Fatalf("unexpected selected providers: %v", selected)
	}

	for _, name := range DefaultProviderNames() {
		if name == "MailTraffic" {
			t.Fatal("MailTraffic must be opt-in")
		}
	}
	found := false
	for _, name := range ProviderNames() {
		if name == "MailTraffic" {
			found = true
		}
	}
	if !found {
		t.Fatal("MailTraffic is missing from available provider names")
	}
}
