package provider

import (
	"context"
	"fmt"

	"github.com/mailcow/prometheus-exporter/lib/mailcowApi"
	"github.com/prometheus/client_golang/prometheus"
)

// A Provider is the common abstraction over collection of metrics in this
// exporter. It can provide one or more prometheus collectors (e.g. gauges,
// histograms, ...) that are updated every time Provide is called.
//
// Provide must return collectors only after successful collection. The
// context is canceled when the Prometheus scrape that triggered collection
// is canceled.
type Provider interface {
	Name() string
	Provide(ctx context.Context, api mailcowApi.MailcowApiClient) ([]prometheus.Collector, error)
}

// Options contains configuration for stateful providers.
type Options struct {
	MailTrafficStateFile string
}

func unavailableResponseError(resource string) error {
	return fmt.Errorf("%s is unavailable", resource)
}

// DefaultProviders returns the providers enabled without additional setup.
// MailTraffic is opt-in because it requires persistent state.
func DefaultProviders() []Provider {
	return []Provider{
		Mailq{},
		Mailbox{},
		Quarantine{},
		Container{},
		Rspamd{},
		Domain{},
		ApiMeta{},
	}
}

// AllProviders returns every available provider, including opt-in providers.
func AllProviders() []Provider {
	return []Provider{
		Mailq{},
		Mailbox{},
		Quarantine{},
		Container{},
		Rspamd{},
		Domain{},
		NewMailTraffic(""),
		ApiMeta{},
	}
}

func providerNames(providers []Provider) []string {
	names := make([]string, 0, len(providers))
	for _, provider := range providers {
		names = append(names, provider.Name())
	}
	return names
}

func ProviderNames() []string {
	return providerNames(AllProviders())
}

func DefaultProviderNames() []string {
	return providerNames(DefaultProviders())
}

func GetProviders(names []string, options ...Options) ([]Provider, error) {
	var opts Options
	if len(options) > 0 {
		opts = options[0]
	}

	providersByName := make(map[string]Provider)
	for _, provider := range AllProviders() {
		if _, ok := provider.(*MailTraffic); ok {
			provider = NewMailTraffic(opts.MailTrafficStateFile)
		}
		providersByName[provider.Name()] = provider
	}

	selectedProviders := make([]Provider, 0)
	for _, name := range names {
		provider, exists := providersByName[name]
		if !exists {
			return selectedProviders, fmt.Errorf(
				"provider with name '%s' does not exist. Valid provider names are %s",
				name,
				ProviderNames(),
			)
		}
		if name == "MailTraffic" && opts.MailTrafficStateFile == "" {
			return selectedProviders, fmt.Errorf(
				"MailTraffic requires a persistent state file; set --mail-traffic-state-file or MAILCOW_EXPORTER_MAIL_TRAFFIC_STATE_FILE",
			)
		}
		selectedProviders = append(selectedProviders, provider)
	}

	return selectedProviders, nil
}
