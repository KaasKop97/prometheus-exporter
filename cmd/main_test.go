package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/mailcow/prometheus-exporter/lib/config"
	"github.com/mailcow/prometheus-exporter/lib/mailcowApi"
	"github.com/mailcow/prometheus-exporter/lib/provider"
	"github.com/prometheus/client_golang/prometheus"
)

type stubProvider struct {
	provide func(context.Context, mailcowApi.MailcowApiClient) ([]prometheus.Collector, error)
}

func (stubProvider) Name() string { return "stub" }

func (p stubProvider) Provide(ctx context.Context, api mailcowApi.MailcowApiClient) ([]prometheus.Collector, error) {
	return p.provide(ctx, api)
}

func testConfig() config.Config {
	return config.Config{
		config.Scheme: "http",
		config.Host:   "mailcow.test",
		config.ApiKey: "key",
	}
}

func gaugeValue(t *testing.T, registry *prometheus.Registry, name string) (float64, bool) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			if metric.Gauge != nil {
				return metric.Gauge.GetValue(), true
			}
		}
	}
	return 0, false
}

func providerSuccessValue(t *testing.T, registry *prometheus.Registry, providerName string) (float64, bool) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "mailcow_exporter_success" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "provider" && label.GetValue() == providerName && metric.Gauge != nil {
					return metric.Gauge.GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func TestCollectMetricsSkipsFailedProviderCollectors(t *testing.T) {
	p := stubProvider{
		provide: func(context.Context, mailcowApi.MailcowApiClient) ([]prometheus.Collector, error) {
			gauge := prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "mailcow_test_failed_provider",
				Help: "Test metric from a failed provider.",
			})
			gauge.Set(99)
			return []prometheus.Collector{gauge}, errors.New("collection failed")
		},
	}

	registry := collectMetrics(context.Background(), []provider.Provider{p}, testConfig())
	if _, found := gaugeValue(t, registry, "mailcow_test_failed_provider"); found {
		t.Fatal("failed provider exported a metric sample")
	}
	value, found := providerSuccessValue(t, registry, fmt.Sprintf("%T", p))
	if !found {
		t.Fatal("missing provider success metric")
	}
	if value != 0 {
		t.Fatalf("expected failed provider success value 0, got %v", value)
	}
}

func TestCollectMetricsRegistersSuccessfulProviderCollectors(t *testing.T) {
	p := stubProvider{
		provide: func(context.Context, mailcowApi.MailcowApiClient) ([]prometheus.Collector, error) {
			gauge := prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "mailcow_test_successful_provider",
				Help: "Test metric from a successful provider.",
			})
			gauge.Set(7)
			return []prometheus.Collector{gauge}, nil
		},
	}

	registry := collectMetrics(context.Background(), []provider.Provider{p}, testConfig())
	value, found := gaugeValue(t, registry, "mailcow_test_successful_provider")
	if !found || value != 7 {
		t.Fatalf("expected successful provider metric value 7, got %v (found %t)", value, found)
	}
	success, found := providerSuccessValue(t, registry, fmt.Sprintf("%T", p))
	if !found || success != 1 {
		t.Fatalf("expected provider success value 1, got %v (found %t)", success, found)
	}
}

func TestCollectMetricsStopsWhenContextIsCanceled(t *testing.T) {
	calls := 0
	p := stubProvider{
		provide: func(context.Context, mailcowApi.MailcowApiClient) ([]prometheus.Collector, error) {
			calls++
			return nil, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	collectMetrics(ctx, []provider.Provider{p}, testConfig())
	if calls != 0 {
		t.Fatalf("expected no provider calls after cancellation, got %d", calls)
	}
}
