package metrics

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func server(t *testing.T, h http.HandlerFunc) *Prometheus {
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return &Prometheus{URL: s.URL, Window: time.Minute, Client: s.Client()}
}

func TestTraffic(t *testing.T) {
	p := server(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if !strings.Contains(q, `namespace="shop",pod_template_hash="abc"`) || !strings.Contains(q, "[60s]") {
			t.Errorf("query is not limited to one version: %s", q)
		}
		v := "200"
		switch {
		case strings.Contains(q, "histogram_quantile"):
			v = "0.25"
		case strings.Contains(q, "5.."):
			v = "20"
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"%s"]}]}}`, v)
	})
	got, err := p.Traffic(context.Background(), "shop", "abc")
	if err != nil {
		t.Fatal(err)
	}
	if got.Requests != 200 || got.ErrorRate() != 0.1 || got.P95 != 250*time.Millisecond {
		t.Fatalf("got %+v", got)
	}
}

func TestQueryEdgeCases(t *testing.T) {
	cases := map[string]struct {
		status  int
		body    string
		wantErr bool
	}{
		"no series":    {200, `{"status":"success","data":{"result":[]}}`, false},
		"NaN":          {200, `{"status":"success","data":{"result":[{"value":[1,"NaN"]}]}}`, false},
		"infinite":     {200, `{"status":"success","data":{"result":[{"value":[1,"+Inf"]}]}}`, true},
		"server error": {503, ``, true},
		"not JSON":     {200, `<html>`, true},
		"query failed": {200, `{"status":"error"}`, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := server(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.status)
				fmt.Fprint(w, c.body)
			})
			v, err := p.query(context.Background(), "up")
			if (err != nil) != c.wantErr || v != 0 {
				t.Fatalf("got %v, %v", v, err)
			}
		})
	}
}
