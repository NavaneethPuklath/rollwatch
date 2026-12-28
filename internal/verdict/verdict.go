// Package verdict decides what to do with a release. It has no I/O, so every rule can be tested directly.
package verdict

import (
	"fmt"
	"strings"
	"time"
)

type Action string

const (
	Wait     Action = "wait"
	Pause    Action = "pause"
	Promote  Action = "promote"
	Rollback Action = "rollback"
)

// Limits are set per Deployment through annotations.
type Limits struct {
	MaxErrorRate float64       // 0.05 means 5%
	MaxP95       time.Duration // 0 turns the latency rule off
	MinRequests  float64       // 0 turns all traffic rules off
	Observe      time.Duration // healthy time needed after the rollout completes
	Deadline     time.Duration // longest time a rollout may take to complete
}

// Traffic is what one version served during the query window.
type Traffic struct {
	Requests float64
	Errors   float64
	P95      time.Duration
}

func (t Traffic) ErrorRate() float64 {
	if t.Requests == 0 {
		return 0
	}
	return t.Errors / t.Requests
}

type Observation struct {
	Now           time.Time
	Started       time.Time
	CompleteSince time.Time // zero while the rollout is still in progress
	PodFailures   []string
	New           Traffic
	Stable        Traffic // the previous version, while it still has pods
	MetricsErr    error
}

type Decision struct {
	Action Action
	Reason string // short and fixed, safe to use as a metric label
	Detail string
}

func Decide(l Limits, o Observation) Decision {
	if len(o.PodFailures) > 0 {
		return Decision{Rollback, "pod-failure", strings.Join(o.PodFailures, "; ")}
	}

	useTraffic := l.MinRequests > 0
	if useTraffic && o.MetricsErr == nil && o.New.Requests >= l.MinRequests {
		if reason, detail := breach(l, o.New); reason != "" {
			// If the old version is failing the same way, the release is not the cause and a rollback will not help.
			if o.Stable.Requests >= l.MinRequests {
				if stableReason, _ := breach(l, o.Stable); stableReason == reason {
					return Decision{Pause, "shared-outage", "new and stable versions both breach " + reason + ": " + detail}
				}
			}
			return Decision{Rollback, reason, detail}
		}
	}

	if o.CompleteSince.IsZero() {
		if took := o.Now.Sub(o.Started); took > l.Deadline {
			return Decision{Rollback, "deadline", fmt.Sprintf("rollout not complete after %s", took.Round(time.Second))}
		}
		return Decision{Wait, "rolling-out", ""}
	}
	if o.Now.Sub(o.CompleteSince) < l.Observe {
		return Decision{Wait, "observing", ""}
	}
	if useTraffic {
		// Missing data is not good news: never promote without it, and never roll back because of it.
		if o.MetricsErr != nil {
			return Decision{Wait, "metrics-unavailable", o.MetricsErr.Error()}
		}
		if o.New.Requests < l.MinRequests {
			return Decision{Wait, "low-traffic", fmt.Sprintf("%.0f of %.0f requests needed", o.New.Requests, l.MinRequests)}
		}
	}
	return Decision{Promote, "healthy", fmt.Sprintf("%.2f%% errors, p95 %s", 100*o.New.ErrorRate(), o.New.P95.Round(time.Millisecond))}
}

func breach(l Limits, t Traffic) (reason, detail string) {
	if rate := t.ErrorRate(); rate > l.MaxErrorRate {
		return "error-rate", fmt.Sprintf("%.1f%% of %.0f requests failed (limit %.1f%%)", 100*rate, t.Requests, 100*l.MaxErrorRate)
	}
	if l.MaxP95 > 0 && t.P95 > l.MaxP95 {
		return "latency", fmt.Sprintf("p95 is %s (limit %s)", t.P95.Round(time.Millisecond), l.MaxP95)
	}
	return "", ""
}
