// Package controller watches Deployments that opt in, and promotes or rolls back each new version.
//
// All state lives in annotations on the Deployment, so a new leader can carry on where the old one stopped.
package controller

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/NavaneethPuklath/rollwatch/internal/report"
	"github.com/NavaneethPuklath/rollwatch/internal/verdict"
)

const (
	// Set by the user.
	annWatch        = "rollwatch/watch"
	annMaxErrorRate = "rollwatch/max-error-rate"
	annMaxP95       = "rollwatch/max-p95"
	annMinRequests  = "rollwatch/min-requests"
	annObserve      = "rollwatch/observe"
	annDeadline     = "rollwatch/deadline"
	// Set by Rollwatch.
	annStable   = "rollwatch/stable"   // pod-template-hash of the last promoted version
	annWatching = "rollwatch/watching" // hash@unix-time when the new version was first seen
	annComplete = "rollwatch/complete" // hash@unix-time when its rollout completed
	annPaused   = "rollwatch/paused"   // "true" when Rollwatch, not a person, paused the rollout
	annRecover  = "rollwatch/recover"  // hash@unix-time when a shared outage was last seen to end
	annResult   = "rollwatch/result"   // last outcome

	revision = "deployment.kubernetes.io/revision"
	hashKey  = appsv1.DefaultDeploymentUniqueLabelKey
)

var (
	decisions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "rollwatch_decisions_total", Help: "Final decisions on releases.",
	}, []string{"action", "reason"})
	decisionSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rollwatch_decision_seconds", Help: "Time from first seeing a release to deciding on it.",
		Buckets: []float64{5, 10, 20, 30, 60, 120, 300, 600},
	}, []string{"action"})
	reconcileErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "rollwatch_reconcile_errors_total", Help: "Reconciles that failed and will be retried.",
	})
	holding = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rollwatch_holding", Help: "1 while a release is held because it cannot be judged.",
	}, []string{"namespace", "deployment", "reason"})
)

type TrafficSource interface {
	Traffic(ctx context.Context, namespace, hash string) (verdict.Traffic, error)
}

type Summarizer interface {
	Summarize(ctx context.Context, markdown string) (string, error)
}

type Controller struct {
	Client          kubernetes.Interface
	Metrics         TrafficSource
	Summarizer      Summarizer // optional
	ReportNamespace string
	Interval        time.Duration // how often a release in progress is checked
	Window          time.Duration // time range that traffic queries look back over
	Now             func() time.Time
}

func (c *Controller) Run(ctx context.Context, workers int) error {
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()
	factory := informers.NewSharedInformerFactory(c.Client, 10*time.Minute)
	informer := factory.Apps().V1().Deployments().Informer()
	enqueue := func(obj any) {
		if d, ok := obj.(*appsv1.Deployment); ok && d.Annotations[annWatch] == "true" {
			queue.Add(d.Namespace + "/" + d.Name)
		}
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, obj any) { enqueue(obj) },
	}); err != nil {
		return err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return fmt.Errorf("deployment cache did not sync")
	}
	for range workers {
		go wait.UntilWithContext(ctx, func(ctx context.Context) {
			for c.next(ctx, queue) {
			}
		}, time.Second)
	}
	<-ctx.Done()
	return nil
}

func (c *Controller) next(ctx context.Context, queue workqueue.TypedRateLimitingInterface[string]) bool {
	key, stop := queue.Get()
	if stop {
		return false
	}
	defer queue.Done(key)
	again, err := c.Reconcile(ctx, key)
	switch {
	case apierrors.IsConflict(err): // someone else changed the Deployment, so look again
		queue.AddRateLimited(key)
	case err != nil:
		reconcileErrors.Inc()
		slog.Error("reconcile failed", "deployment", key, "error", err)
		queue.AddRateLimited(key)
	default:
		queue.Forget(key)
		if again > 0 {
			queue.AddAfter(key, again)
		}
	}
	return true
}

// Reconcile checks one Deployment. It returns how long to wait before checking again, or 0 to wait for a change.
func (c *Controller) Reconcile(ctx context.Context, key string) (time.Duration, error) {
	namespace, name, _ := strings.Cut(key, "/")
	d, err := c.Client.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		holding.DeletePartialMatch(prometheus.Labels{"namespace": namespace, "deployment": name})
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if d.Annotations[annWatch] != "true" || d.DeletionTimestamp != nil || d.Spec.Replicas != nil && *d.Spec.Replicas == 0 {
		return 0, nil
	}
	if d.Status.ObservedGeneration < d.Generation {
		return c.Interval, nil // Kubernetes has not acted on the latest change yet
	}
	limits, err := parseLimits(d.Annotations)
	if err != nil {
		c.event(ctx, d, corev1.EventTypeWarning, "InvalidLimits", err.Error())
		return 0, nil // retried when the Deployment changes
	}
	current, stable, err := c.replicaSets(ctx, d)
	if err != nil {
		return 0, err
	}
	if current == nil {
		return c.Interval, nil
	}
	hash := current.Labels[hashKey]
	if hash == d.Annotations[annStable] {
		return 0, c.settle(ctx, d)
	}
	if d.Spec.Paused && d.Annotations[annPaused] != "true" {
		return 0, nil // paused by a person
	}

	now := c.Now()
	started, ok := parseStamp(d.Annotations[annWatching], hash)
	if !ok {
		slog.Info("watching release", "deployment", key, "version", hash)
		return c.Interval, c.update(ctx, d, func(d *appsv1.Deployment) {
			d.Annotations[annWatching] = stamp(hash, now)
			delete(d.Annotations, annComplete)
		})
	}
	complete := rolledOut(d)
	since, marked := parseStamp(d.Annotations[annComplete], hash)
	if complete != marked {
		return c.Interval, c.update(ctx, d, func(d *appsv1.Deployment) {
			if complete {
				d.Annotations[annComplete] = stamp(hash, now)
			} else {
				delete(d.Annotations, annComplete) // a pod became unavailable, so the healthy time starts over
			}
		})
	}

	pods, err := c.pods(ctx, namespace, d, hash)
	if err != nil {
		return 0, err
	}
	obs := verdict.Observation{Now: now, Started: started, CompleteSince: since, PodFailures: podFailures(pods)}
	if limits.MinRequests > 0 {
		obs.New, obs.MetricsErr = c.Metrics.Traffic(ctx, namespace, hash)
		if stable != nil && obs.MetricsErr == nil {
			obs.Stable, obs.MetricsErr = c.Metrics.Traffic(ctx, namespace, stable.Labels[hashKey])
		}
	}
	decision := verdict.Decide(limits, obs)
	log := slog.With("deployment", key, "version", hash, "action", decision.Action, "reason", decision.Reason, "detail", decision.Detail)

	recoverSince, recovering := parseStamp(d.Annotations[annRecover], hash)
	recovered := recovering && now.Sub(recoverSince) > c.Window

	holding.DeletePartialMatch(prometheus.Labels{"namespace": namespace, "deployment": name})
	switch decision.Action {
	case verdict.Wait:
		if decision.Reason == "metrics-unavailable" || decision.Reason == "low-traffic" {
			holding.WithLabelValues(namespace, name, decision.Reason).Set(1)
		}
		if d.Spec.Paused { // the shared outage is over: continue, with a fresh deadline
			if !recovered {
				return c.Interval, c.markRecovering(ctx, d, hash, now, recovering)
			}
			log.Info("resuming rollout")
			return c.Interval, c.update(ctx, d, func(d *appsv1.Deployment) {
				d.Spec.Paused = false
				delete(d.Annotations, annPaused)
				delete(d.Annotations, annRecover)
				d.Annotations[annWatching] = stamp(hash, now)
			})
		}
		return c.Interval, nil

	case verdict.Pause:
		holding.WithLabelValues(namespace, name, decision.Reason).Set(1)
		if d.Spec.Paused {
			if !recovering {
				return c.Interval, nil
			}
			return c.Interval, c.update(ctx, d, func(d *appsv1.Deployment) { delete(d.Annotations, annRecover) })
		}
		log.Warn("pausing rollout")
		err := c.update(ctx, d, func(d *appsv1.Deployment) {
			d.Spec.Paused = true
			d.Annotations[annPaused] = "true"
		})
		if err == nil {
			c.event(ctx, d, corev1.EventTypeWarning, "ReleasePaused", decision.Detail)
		}
		return c.Interval, err

	case verdict.Promote:
		if err := c.update(ctx, d, func(d *appsv1.Deployment) {
			clearProgress(d)
			d.Annotations[annStable] = hash
			d.Annotations[annResult] = "promoted " + hash
		}); err != nil {
			return 0, err
		}
		log.Info("promoted release", "took", now.Sub(started).String())
		c.count(decision, now.Sub(started))
		c.event(ctx, d, corev1.EventTypeNormal, "ReleasePromoted", decision.Detail)
		return 0, nil
	}

	// Rollback.
	if d.Spec.Paused && !recovered && decision.Reason != "pod-failure" {
		// The window still holds requests from the outage, and they do not fall equally on both versions.
		return c.Interval, c.markRecovering(ctx, d, hash, now, recovering)
	}
	if stable == nil {
		result := "failed " + hash + ": " + decision.Reason + ", no earlier version to restore"
		if d.Annotations[annResult] == result {
			return c.Interval, nil // already reported
		}
		if err := c.update(ctx, d, func(d *appsv1.Deployment) { d.Annotations[annResult] = result }); err != nil {
			return 0, err
		}
		log.Error("release failed and there is no earlier version to restore")
		c.event(ctx, d, corev1.EventTypeWarning, "ReleaseFailed", decision.Reason+": "+decision.Detail+" (no earlier version to restore)")
		return c.Interval, nil
	}
	// The evidence disappears with the pods, so collect it first.
	rep := report.Report{
		Deployment: key, BadHash: hash, StableHash: stable.Labels[hashKey], Decision: decision,
		Started: started, Decided: now, New: obs.New, Stable: obs.Stable,
	}
	c.evidence(ctx, &rep, pods)
	// One write restores the version and records why. It fails if anyone changed the Deployment since it was read.
	if err := c.update(ctx, d, func(d *appsv1.Deployment) {
		clearProgress(d)
		d.Spec.Paused = false
		d.Spec.Template = *stable.Spec.Template.DeepCopy()
		delete(d.Spec.Template.Labels, hashKey)
		d.Annotations[annResult] = "rolled-back " + hash + ": " + decision.Reason
	}); err != nil {
		return 0, err
	}
	log.Warn("rolled back release", "restored", rep.StableHash, "took", now.Sub(started).String())
	c.count(decision, now.Sub(started))
	c.event(ctx, d, corev1.EventTypeWarning, "ReleaseRolledBack", decision.Reason+": "+decision.Detail)
	if err := c.store(ctx, d, rep); err != nil {
		slog.Error("could not store the incident report", "deployment", key, "error", err)
	}
	return 0, nil
}

// settle clears leftover state once the stable version is live again, for example after someone rolls back by hand.
func (c *Controller) settle(ctx context.Context, d *appsv1.Deployment) error {
	holding.DeletePartialMatch(prometheus.Labels{"namespace": d.Namespace, "deployment": d.Name})
	if d.Annotations[annWatching] == "" && d.Annotations[annPaused] == "" {
		return nil
	}
	return c.update(ctx, d, func(d *appsv1.Deployment) {
		if d.Annotations[annPaused] == "true" {
			d.Spec.Paused = false
		}
		clearProgress(d)
	})
}

func clearProgress(d *appsv1.Deployment) {
	delete(d.Annotations, annWatching)
	delete(d.Annotations, annComplete)
	delete(d.Annotations, annPaused)
	delete(d.Annotations, annRecover)
}

// markRecovering notes when a shared outage ended. Traffic is judged again once the query window holds nothing older.
func (c *Controller) markRecovering(ctx context.Context, d *appsv1.Deployment, hash string, now time.Time, marked bool) error {
	if marked {
		return nil
	}
	return c.update(ctx, d, func(d *appsv1.Deployment) { d.Annotations[annRecover] = stamp(hash, now) })
}

func (c *Controller) count(d verdict.Decision, took time.Duration) {
	decisions.WithLabelValues(string(d.Action), d.Reason).Inc()
	decisionSeconds.WithLabelValues(string(d.Action)).Observe(took.Seconds())
}

// update writes with the resourceVersion that was read, so it fails if the Deployment changed in between.
func (c *Controller) update(ctx context.Context, d *appsv1.Deployment, change func(*appsv1.Deployment)) error {
	next := d.DeepCopy()
	change(next)
	_, err := c.Client.AppsV1().Deployments(d.Namespace).Update(ctx, next, metav1.UpdateOptions{FieldManager: "rollwatch"})
	return err
}

// replicaSets returns the ReplicaSet of the live version and of the last promoted one. Either can be nil.
func (c *Controller) replicaSets(ctx context.Context, d *appsv1.Deployment) (current, stable *appsv1.ReplicaSet, err error) {
	list, err := c.Client.AppsV1().ReplicaSets(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: metav1.FormatLabelSelector(d.Spec.Selector)})
	if err != nil {
		return nil, nil, err
	}
	for i := range list.Items {
		rs := &list.Items[i]
		if !metav1.IsControlledBy(rs, d) {
			continue
		}
		if rs.Annotations[revision] == d.Annotations[revision] {
			current = rs
		}
		if rs.Labels[hashKey] == d.Annotations[annStable] {
			stable = rs
		}
	}
	return current, stable, nil
}

func (c *Controller) pods(ctx context.Context, namespace string, d *appsv1.Deployment, hash string) ([]corev1.Pod, error) {
	selector := metav1.FormatLabelSelector(metav1.AddLabelToSelector(d.Spec.Selector.DeepCopy(), hashKey, hash))
	list, err := c.Client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func rolledOut(d *appsv1.Deployment) bool {
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	s := d.Status
	return s.UpdatedReplicas == want && s.Replicas == want && s.AvailableReplicas == want
}

// podFailures lists containers that Kubernetes has retried and given up on for now. A single restart is not enough.
func podFailures(pods []corev1.Pod) []string {
	var out []string
	for _, p := range pods {
		for _, s := range append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
			if s.State.Waiting == nil {
				continue
			}
			switch reason := s.State.Waiting.Reason; reason {
			case "CrashLoopBackOff", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError":
				msg := fmt.Sprintf("%s/%s: %s", p.Name, s.Name, reason)
				if t := s.LastTerminationState.Terminated; t != nil {
					msg += fmt.Sprintf(" (last exit %d, %s)", t.ExitCode, t.Reason)
				}
				out = append(out, msg)
			}
		}
	}
	return out
}

// evidence is best effort: a missing log must not delay the rollback.
func (c *Controller) evidence(ctx context.Context, r *report.Report, pods []corev1.Pod) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if len(pods) == 0 {
		return
	}
	namespace := pods[0].Namespace
	names := map[string]bool{}
	for _, p := range pods {
		names[p.Name] = true
		var restarts int32
		for _, s := range p.Status.ContainerStatuses {
			restarts += s.RestartCount
		}
		r.Pods = append(r.Pods, fmt.Sprintf("%s: %s, %d restarts, node %s", p.Name, p.Status.Phase, restarts, p.Spec.NodeName))
	}
	if events, err := c.Client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{FieldSelector: "type=Warning"}); err == nil {
		for _, e := range events.Items {
			if names[e.InvolvedObject.Name] && len(r.Events) < 10 {
				r.Events = append(r.Events, fmt.Sprintf("%s: %s (x%d)", e.Reason, e.Message, max(e.Count, 1)))
			}
		}
	}
	lines, limit := int64(20), int64(16<<10)
	for _, p := range pods {
		for _, s := range p.Status.ContainerStatuses {
			opts := &corev1.PodLogOptions{Container: s.Name, TailLines: &lines, LimitBytes: &limit, Previous: s.RestartCount > 0}
			stream, err := c.Client.CoreV1().Pods(namespace).GetLogs(p.Name, opts).Stream(ctx)
			if err != nil {
				continue
			}
			b, _ := io.ReadAll(stream)
			stream.Close()
			if len(b) > 0 {
				r.Logs = string(b)
				return
			}
		}
	}
}

func (c *Controller) store(ctx context.Context, d *appsv1.Deployment, r report.Report) error {
	markdown := r.Markdown()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "incident-",
			Namespace:    c.ReportNamespace,
			Labels:       map[string]string{"app.kubernetes.io/managed-by": "rollwatch", "rollwatch/version": r.BadHash},
			Annotations:  map[string]string{"rollwatch/deployment": r.Deployment},
		},
		Data: map[string]string{"report.md": markdown},
	}
	cm, err := c.Client.CoreV1().ConfigMaps(c.ReportNamespace).Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	slog.Info("stored incident report", "deployment", r.Deployment, "configmap", cm.Name)
	if c.Summarizer == nil {
		return nil
	}
	// The report is already saved, so a slow or failed summary loses nothing.
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	summary, err := c.Summarizer.Summarize(ctx, markdown)
	if err != nil {
		return fmt.Errorf("AI summary: %w", err)
	}
	cm = cm.DeepCopy()
	cm.Data["ai-summary.md"] = summary
	_, err = c.Client.CoreV1().ConfigMaps(c.ReportNamespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (c *Controller) event(ctx context.Context, d *appsv1.Deployment, kind, reason, message string) {
	if len(message) > 1000 {
		message = message[:1000]
	}
	now := metav1.NewTime(c.Now())
	_, err := c.Client.CoreV1().Events(d.Namespace).Create(ctx, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{GenerateName: d.Name + "-", Namespace: d.Namespace},
		InvolvedObject: corev1.ObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Namespace: d.Namespace, Name: d.Name, UID: d.UID},
		Type:           kind, Reason: reason, Message: report.Redact(message),
		Source: corev1.EventSource{Component: "rollwatch"}, FirstTimestamp: now, LastTimestamp: now, Count: 1,
	}, metav1.CreateOptions{})
	if err != nil {
		slog.Error("could not write event", "deployment", d.Namespace+"/"+d.Name, "error", err)
	}
}

func parseLimits(a map[string]string) (verdict.Limits, error) {
	l := verdict.Limits{MaxErrorRate: 0.05, MinRequests: 50, Observe: time.Minute, Deadline: 10 * time.Minute}
	for key, dst := range map[string]*float64{annMaxErrorRate: &l.MaxErrorRate, annMinRequests: &l.MinRequests} {
		if s, ok := a[key]; ok {
			v, err := strconv.ParseFloat(s, 64)
			if err != nil || !(v >= 0) || key == annMaxErrorRate && v > 1 {
				return l, fmt.Errorf("%s: %q is not valid", key, s)
			}
			*dst = v
		}
	}
	for key, dst := range map[string]*time.Duration{annMaxP95: &l.MaxP95, annObserve: &l.Observe, annDeadline: &l.Deadline} {
		if s, ok := a[key]; ok {
			v, err := time.ParseDuration(s)
			if err != nil || v < 0 {
				return l, fmt.Errorf("%s: %q is not valid", key, s)
			}
			*dst = v
		}
	}
	return l, nil
}

func stamp(hash string, t time.Time) string { return fmt.Sprintf("%s@%d", hash, t.Unix()) }

// parseStamp returns false when the stamp is missing or belongs to another version.
func parseStamp(s, hash string) (time.Time, bool) {
	h, unix, ok := strings.Cut(s, "@")
	if !ok || h != hash {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(unix, 10, 64)
	return time.Unix(n, 0), err == nil
}
