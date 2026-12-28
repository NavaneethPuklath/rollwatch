package verdict

import (
	"errors"
	"testing"
	"time"
)

func TestDecide(t *testing.T) {
	now := time.Unix(10_000, 0)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	limits := Limits{MaxErrorRate: 0.05, MaxP95: 300 * time.Millisecond, MinRequests: 50, Observe: time.Minute, Deadline: 10 * time.Minute}
	good := Traffic{Requests: 100, Errors: 1, P95: 20 * time.Millisecond}
	failing := Traffic{Requests: 100, Errors: 30, P95: 20 * time.Millisecond}
	slow := Traffic{Requests: 100, P95: 800 * time.Millisecond}
	done := ago(2 * time.Minute)
	down := errors.New("connection refused")

	noTraffic := limits
	noTraffic.MinRequests = 0

	cases := []struct {
		name   string
		limits Limits
		obs    Observation
		action Action
		reason string
	}{
		{"healthy", limits, Observation{CompleteSince: done, New: good}, Promote, "healthy"},
		{"still rolling out", limits, Observation{New: good}, Wait, "rolling-out"},
		{"not observed long enough", limits, Observation{CompleteSince: ago(time.Second), New: good}, Wait, "observing"},
		{"errors during rollout", limits, Observation{New: failing, Stable: good}, Rollback, "error-rate"},
		{"errors with no stable traffic", limits, Observation{CompleteSince: done, New: failing}, Rollback, "error-rate"},
		{"slow", limits, Observation{New: slow, Stable: good}, Rollback, "latency"},
		{"both versions fail", limits, Observation{New: failing, Stable: failing}, Pause, "shared-outage"},
		{"both versions slow", limits, Observation{New: slow, Stable: slow}, Pause, "shared-outage"},
		{"stable slow but new one errors", limits, Observation{New: failing, Stable: slow}, Rollback, "error-rate"},
		{"stable failing on too few requests", limits, Observation{New: failing, Stable: Traffic{Requests: 2, Errors: 2}}, Rollback, "error-rate"},
		{"errors on too few requests", limits, Observation{New: Traffic{Requests: 10, Errors: 10}}, Wait, "rolling-out"},
		{"exactly at the error limit", limits, Observation{CompleteSince: done, New: Traffic{Requests: 100, Errors: 5}}, Promote, "healthy"},
		{"metrics down", limits, Observation{CompleteSince: done, MetricsErr: down}, Wait, "metrics-unavailable"},
		{"too little traffic", limits, Observation{CompleteSince: done, New: Traffic{Requests: 3}}, Wait, "low-traffic"},
		{"crash beats missing metrics", limits, Observation{PodFailures: []string{"x"}, MetricsErr: down}, Rollback, "pod-failure"},
		{"deadline passed", limits, Observation{Started: ago(11 * time.Minute)}, Rollback, "deadline"},
		{"traffic rules off", noTraffic, Observation{CompleteSince: done, MetricsErr: down}, Promote, "healthy"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.obs.Now = now
			if c.obs.Started.IsZero() {
				c.obs.Started = ago(3 * time.Minute)
			}
			got := Decide(c.limits, c.obs)
			if got.Action != c.action || got.Reason != c.reason {
				t.Fatalf("got %s/%s, want %s/%s", got.Action, got.Reason, c.action, c.reason)
			}
		})
	}
}
