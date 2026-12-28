package productdelivery

import (
	"context"
	"io"
	"net/http"
	"time"
)

const productDeliveryUserAgent = "datapan-health-product-delivery/1"

type fetchResult struct {
	status int
	body   []byte
	err    bool
}

// fetchRaw performs one bounded, redirect-free GET. Errors are returned as a
// boolean only: callers map them to fixed reason codes and never expose a URL
// or transport message.
func fetchRaw(ctx context.Context, rawURL string, timeout time.Duration, maxBytes int64) fetchResult {
	if timeout <= 0 || maxBytes <= 0 {
		return fetchResult{err: true}
	}
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return fetchResult{err: true}
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", productDeliveryUserAgent)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	response, err := client.Do(request)
	if err != nil {
		return fetchResult{err: true}
	}
	defer response.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(response.Body, maxBytes+1))
	if readErr != nil || int64(len(body)) > maxBytes {
		return fetchResult{err: true}
	}
	return fetchResult{status: response.StatusCode, body: body}
}
