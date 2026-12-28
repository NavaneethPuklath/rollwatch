// Package metrics reads per-version traffic from the Prometheus HTTP API.
package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/NavaneethPuklath/rollwatch/internal/verdict"
)

type Prometheus struct {
	URL    string
	Window time.Duration
	Client *http.Client
}

// Traffic returns what the pods with this pod-template-hash served during the window.
func (p *Prometheus) Traffic(ctx context.Context, namespace, hash string) (verdict.Traffic, error) {
	window := fmt.Sprintf("%ds", int(p.Window.Seconds()))
	sel := fmt.Sprintf(`namespace=%q,pod_template_hash=%q`, namespace, hash)
	var t verdict.Traffic
	var err error
	if t.Requests, err = p.query(ctx, fmt.Sprintf(`sum(increase(http_requests_total{%s}[%s]))`, sel, window)); err != nil {
		return t, err
	}
	if t.Errors, err = p.query(ctx, fmt.Sprintf(`sum(increase(http_requests_total{%s,code=~"5.."}[%s]))`, sel, window)); err != nil {
		return t, err
	}
	seconds, err := p.query(ctx, fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{%s}[%s])))`, sel, window))
	t.P95 = time.Duration(seconds * float64(time.Second))
	return t, err
}

// query runs an instant query that returns at most one series. No series, or NaN, counts as 0.
func (p *Prometheus) query(ctx context.Context, q string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL+"/api/v1/query?"+url.Values{"query": {q}}.Encode(), nil)
	if err != nil {
		return 0, err
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("prometheus returned %s", resp.Status)
	}
	var body struct {
		Status string
		Data   struct {
			Result []struct{ Value [2]any }
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, fmt.Errorf("prometheus response: %w", err)
	}
	if body.Status != "success" {
		return 0, fmt.Errorf("prometheus status %q", body.Status)
	}
	if len(body.Data.Result) == 0 {
		return 0, nil
	}
	s, _ := body.Data.Result[0].Value[1].(string)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("prometheus value: %w", err)
	}
	if math.IsNaN(v) {
		return 0, nil
	}
	if math.IsInf(v, 0) {
		return 0, fmt.Errorf("prometheus returned an infinite value")
	}
	return v, nil
}
