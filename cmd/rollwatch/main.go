// Rollwatch rolls back bad Kubernetes releases. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/NavaneethPuklath/rollwatch/internal/controller"
	"github.com/NavaneethPuklath/rollwatch/internal/metrics"
	"github.com/NavaneethPuklath/rollwatch/internal/report"
)

var leader = promauto.NewGauge(prometheus.GaugeOpts{Name: "rollwatch_leader", Help: "1 on the replica that is making decisions."})

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	promURL := flag.String("prometheus", "http://prometheus.monitoring:9090", "Prometheus base URL")
	window := flag.Duration("window", time.Minute, "time range used for traffic queries")
	interval := flag.Duration("interval", 5*time.Second, "how often a release in progress is checked")
	workers := flag.Int("workers", 4, "Deployments checked at the same time")
	aiSummary := flag.Bool("ai-summary", false, "send redacted incident reports to the Claude API for a short explanation")
	flag.Parse()

	id, namespace := os.Getenv("POD_NAME"), os.Getenv("POD_NAMESPACE")
	if id == "" || namespace == "" {
		return errors.New("POD_NAME and POD_NAMESPACE must be set")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	ctl := &controller.Controller{
		Client:          client,
		Metrics:         &metrics.Prometheus{URL: *promURL, Window: *window, Client: &http.Client{Timeout: 5 * time.Second}},
		ReportNamespace: namespace,
		Interval:        *interval,
		Window:          *window,
		Now:             time.Now,
	}
	if *aiSummary {
		ctl.Summarizer = &report.Summarizer{Client: anthropic.NewClient()} // reads ANTHROPIC_API_KEY
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	server := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("metrics server stopped", "error", err)
			stop()
		}
	}()
	defer server.Close()

	var runErr error
	leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Name: "rollwatch", Namespace: namespace},
			Client:     client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: id},
		},
		LeaseDuration: 15 * time.Second,
		RenewDeadline: 10 * time.Second,
		RetryPeriod:   2 * time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) {
				slog.Info("became leader", "pod", id)
				leader.Set(1)
				if runErr = ctl.Run(ctx, *workers); runErr != nil {
					stop()
				}
			},
			OnStoppedLeading: func() { leader.Set(0) },
			OnNewLeader:      func(current string) { slog.Info("leader is", "pod", current) },
		},
	})
	if ctx.Err() == nil {
		return errors.New("lost the leader lease") // restart with a clean state
	}
	return runErr
}
