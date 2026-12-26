package mailcowApi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

// DefaultHTTPTimeout bounds each mailcow API request, including reading its
// response body. The scrape request context can cancel it earlier.
const DefaultHTTPTimeout = 10 * time.Second

type FloatStat struct {
	StatusCode int
	Value      float64
}

type BoolStat struct {
	Value bool
}

// Client for mailcow API
type MailcowApiClient struct {
	Scheme        string
	Host          string
	ApiKey        string
	HTTPClient    *http.Client
	ResponseTimes map[string]FloatStat
	ResponseSizes map[string]FloatStat
	Success       map[string]BoolStat
}

func NewMailcowApiClient(scheme string, host string, apiKey string) MailcowApiClient {
	return MailcowApiClient{
		Scheme:        scheme,
		Host:          host,
		ApiKey:        apiKey,
		HTTPClient:    &http.Client{Timeout: DefaultHTTPTimeout},
		ResponseSizes: map[string]FloatStat{},
		ResponseTimes: map[string]FloatStat{},
		Success:       map[string]BoolStat{},
	}
}

// Given an endpoint, this method will do the HTTP request
// with the correct authentication and unserialize the JSON
// response into a given target reference. The supplied context controls
// cancellation of the request and response body read.
func (api MailcowApiClient) Get(ctx context.Context, endpoint string, target interface{}) error {
	url := fmt.Sprintf("%s://%s/%s", api.Scheme, api.Host, endpoint)
	log.Print(url)

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		api.Success[endpoint] = BoolStat{Value: false}
		return fmt.Errorf(
			"Could not prepare API request to `%s`: %w",
			endpoint,
			err,
		)
	}

	request.Header.Add("X-Api-Key", api.ApiKey)
	client := api.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: DefaultHTTPTimeout}
	}
	start := time.Now()

	// API Request
	response, err := client.Do(request)
	if err != nil {
		if response != nil && response.Body != nil {
			response.Body.Close()
		}
		api.Success[endpoint] = BoolStat{Value: false}
		return fmt.Errorf(
			"could not execute API request to `%s`: %w",
			endpoint,
			err,
		)
	}

	// Metric collection about the API request
	api.ResponseTimes[endpoint] = FloatStat{
		StatusCode: response.StatusCode,
		Value:      float64(time.Since(start).Milliseconds()),
	}

	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		api.Success[endpoint] = BoolStat{Value: false}
		return fmt.Errorf(
			"Could not read API response body from endpoint `%s`: \n%w",
			endpoint,
			err,
		)
	}

	api.ResponseSizes[endpoint] = FloatStat{
		StatusCode: response.StatusCode,
		Value:      float64(len(body)),
	}

	if response.StatusCode != http.StatusOK {
		api.Success[endpoint] = BoolStat{Value: false}
		return fmt.Errorf(
			"Received %d response from endpoint `%s`: \n\nResponse body received: \n%s",
			response.StatusCode,
			endpoint,
			body,
		)
	}

	err = json.Unmarshal(body, target)
	if err != nil {
		api.Success[endpoint] = BoolStat{Value: false}
		return fmt.Errorf(
			"Could not parse JSON response from endpoint `%s`: %w \n\nResponse body received: \n%s",
			endpoint,
			err,
			body,
		)
	}

	api.Success[endpoint] = BoolStat{Value: true}
	return nil
}
