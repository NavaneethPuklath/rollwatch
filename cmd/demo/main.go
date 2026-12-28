// Demo is a small web service with faults that can be switched on, and a load generator to call it.
package main

import (
	"flag"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	load := flag.String("load", "", "send requests to this URL instead of serving")
	rps := flag.Int("rps", 40, "requests per second for -load")
	flag.Parse()

	http.Handle("/metrics", promhttp.Handler())
	http.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})
	if *load != "" {
		go generate(*load, *rps)
	} else {
		serve()
	}
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func serve() {
	if os.Getenv("CRASH") == "true" {
		log.Fatal("cannot connect to database: password=fake-demo-secret rejected")
	}
	errorRate, _ := strconv.ParseFloat(os.Getenv("ERROR_RATE"), 64)
	latency, _ := time.ParseDuration(os.Getenv("LATENCY"))
	dependency := os.Getenv("DEPENDENCY")
	client := &http.Client{Timeout: time.Second}
	requests := promauto.NewCounterVec(prometheus.CounterOpts{Name: "http_requests_total"}, []string{"code"})
	seconds := promauto.NewHistogram(prometheus.HistogramOpts{Name: "http_request_duration_seconds"})

	http.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		start := time.Now()
		time.Sleep(latency)
		code := http.StatusOK
		if rand.Float64() < errorRate {
			code = http.StatusInternalServerError
		}
		if dependency != "" {
			resp, err := client.Get(dependency)
			if err != nil {
				code = http.StatusBadGateway
			} else {
				resp.Body.Close()
			}
		}
		w.WriteHeader(code)
		requests.WithLabelValues(strconv.Itoa(code)).Inc()
		seconds.Observe(time.Since(start).Seconds())
	})
}

func generate(url string, rps int) {
	results := promauto.NewCounterVec(prometheus.CounterOpts{Name: "client_requests_total"}, []string{"result"})
	// A new connection for each request spreads the load over all pods.
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for range time.Tick(time.Second / time.Duration(rps)) {
		go func() {
			result := "ok"
			resp, err := client.Get(url)
			if err != nil {
				result = "failed"
			} else {
				resp.Body.Close()
				if resp.StatusCode >= 500 {
					result = "failed"
				}
			}
			results.WithLabelValues(result).Inc()
		}()
	}
}
