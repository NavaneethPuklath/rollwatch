package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/NavaneethPuklath/rollwatch/internal/verdict"
)

type fakeMetrics struct {
	byHash map[string]verdict.Traffic
	err    error
}

func (f *fakeMetrics) Traffic(_ context.Context, _, hash string) (verdict.Traffic, error) {
	return f.byHash[hash], f.err
}

type fakeSummary struct{ err error }

func (f fakeSummary) Summarize(context.Context, string) (string, error) { return "summary", f.err }

type fixture struct {
	*Controller
	t       *testing.T
	metrics *fakeMetrics
	now     time.Time
}

var (
	good    = verdict.Traffic{Requests: 100}
	failing = verdict.Traffic{Requests: 100, Errors: 40}
)

func replicaSet(hash, rev string) *appsv1.ReplicaSet {
	labels := map[string]string{"app": "cart", hashKey: hash}
	yes := true
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "cart-" + hash, Namespace: "shop", Labels: labels, Annotations: map[string]string{revision: rev},
			OwnerReferences: []metav1.OwnerReference{{UID: "d1", Controller: &yes}}},
		Spec: appsv1.ReplicaSetSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: labels},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "cart:" + hash}}},
		}},
	}
}

// setup returns a Deployment that moved from version "old" (promoted, unless stable is empty) to "new".
func setup(t *testing.T, stable string, pods ...corev1.Pod) *fixture {
	two := int32(2)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "cart", Namespace: "shop", UID: types.UID("d1"), Annotations: map[string]string{
			annWatch: "true", revision: "2", annObserve: "60s"}},
		Spec: appsv1.DeploymentSpec{Replicas: &two, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "cart"}},
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "cart:new"}}}}},
		Status: appsv1.DeploymentStatus{Replicas: 3, UpdatedReplicas: 1, AvailableReplicas: 2},
	}
	if stable != "" {
		d.Annotations[annStable] = stable
	}
	client := fake.NewClientset(d, replicaSet("old", "1"), replicaSet("new", "2"))
	for i := range pods {
		if err := client.Tracker().Add(&pods[i]); err != nil {
			t.Fatal(err)
		}
	}
	f := &fixture{t: t, now: time.Unix(100_000, 0), metrics: &fakeMetrics{byHash: map[string]verdict.Traffic{"new": good, "old": good}}}
	f.Controller = &Controller{Client: client, Metrics: f.metrics, ReportNamespace: "rollwatch", Interval: 5 * time.Second, Window: time.Minute,
		Now: func() time.Time { return f.now }}
	return f
}

func (f *fixture) step() *appsv1.Deployment {
	f.t.Helper()
	if _, err := f.Reconcile(context.Background(), "shop/cart"); err != nil {
		f.t.Fatal(err)
	}
	f.now = f.now.Add(5 * time.Second)
	return f.get()
}

func (f *fixture) get() *appsv1.Deployment {
	f.t.Helper()
	d, err := f.Client.AppsV1().Deployments("shop").Get(context.Background(), "cart", metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	return d
}

func (f *fixture) finishRollout() {
	d := f.get()
	d.Status = appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 2, AvailableReplicas: 2}
	if _, err := f.Client.AppsV1().Deployments("shop").UpdateStatus(context.Background(), d, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) reports() []corev1.ConfigMap {
	l, err := f.Client.CoreV1().ConfigMaps("rollwatch").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	return l.Items
}

func image(d *appsv1.Deployment) string { return d.Spec.Template.Spec.Containers[0].Image }

func TestPromotesHealthyRelease(t *testing.T) {
	f := setup(t, "old")
	f.step() // starts watching
	f.finishRollout()
	if d := f.step(); d.Annotations[annComplete] == "" || d.Annotations[annStable] != "old" {
		t.Fatalf("should be observing: %v", d.Annotations)
	}
	f.now = f.now.Add(time.Minute)
	d := f.step()
	if d.Annotations[annStable] != "new" || d.Annotations[annResult] != "promoted new" || d.Annotations[annWatching] != "" {
		t.Fatalf("not promoted cleanly: %v", d.Annotations)
	}
}

func TestRollsBackFailingRelease(t *testing.T) {
	f := setup(t, "old")
	f.Summarizer = fakeSummary{}
	f.metrics.byHash["new"] = failing
	f.step()
	d := f.step()
	if image(d) != "cart:old" || d.Annotations[annResult] != "rolled-back new: error-rate" {
		t.Fatalf("not rolled back: %s %v", image(d), d.Annotations)
	}
	if _, ok := d.Spec.Template.Labels[hashKey]; ok {
		t.Error("the pod-template-hash label must not be copied into the Deployment")
	}
	r := f.reports()
	if len(r) != 1 || !strings.Contains(r[0].Data["report.md"], "40.0%") || r[0].Data["ai-summary.md"] != "summary" {
		t.Fatalf("unexpected reports: %+v", r)
	}
}

func TestAIFailureDoesNotAffectRollback(t *testing.T) {
	f := setup(t, "old")
	f.Summarizer = fakeSummary{errors.New("overloaded")}
	f.metrics.byHash["new"] = failing
	f.step()
	if d := f.step(); image(d) != "cart:old" || len(f.reports()) != 1 {
		t.Fatal("the rollback and report must not depend on the summary")
	}
}

func TestRollsBackCrashLoop(t *testing.T) {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cart-new-1", Namespace: "shop", Labels: map[string]string{"app": "cart", hashKey: "new"}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", RestartCount: 2,
			State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}}}}},
	}
	f := setup(t, "old", pod)
	f.metrics.err = errors.New("down")
	f.step()
	if d := f.step(); image(d) != "cart:old" {
		t.Fatal("not rolled back")
	}
	if r := f.reports(); len(r) != 1 || !strings.Contains(r[0].Data["report.md"], "OOMKilled") {
		t.Fatalf("unexpected reports: %+v", r)
	}
}

func TestSharedOutagePausesThenResumes(t *testing.T) {
	f := setup(t, "old")
	f.metrics.byHash = map[string]verdict.Traffic{"new": failing, "old": failing}
	f.step()
	if d := f.step(); !d.Spec.Paused || image(d) != "cart:new" {
		t.Fatal("should pause and keep the release")
	}
	// Leftover outage requests can push only the new version over its limit. That must not count against it.
	f.metrics.byHash = map[string]verdict.Traffic{"new": failing, "old": good}
	if d := f.step(); !d.Spec.Paused || image(d) != "cart:new" {
		t.Fatal("must not blame the release while the window still holds the outage")
	}
	f.metrics.byHash["new"] = good
	f.now = f.now.Add(30 * time.Second)
	if d := f.step(); !d.Spec.Paused {
		t.Fatal("resumed before the window was clean")
	}
	f.now = f.now.Add(time.Minute)
	if d := f.step(); d.Spec.Paused || d.Annotations[annPaused] != "" || d.Annotations[annRecover] != "" {
		t.Fatalf("should resume: %v", d.Annotations)
	}
}

func TestRollsBackAfterOutageIfStillFailing(t *testing.T) {
	f := setup(t, "old")
	f.metrics.byHash = map[string]verdict.Traffic{"new": failing, "old": failing}
	f.step()
	f.step()
	f.metrics.byHash["old"] = good
	f.step()
	f.now = f.now.Add(2 * time.Minute)
	if d := f.step(); d.Spec.Paused || image(d) != "cart:old" {
		t.Fatal("a release that still fails on clean data must be rolled back")
	}
}

func TestHoldsWithoutMetrics(t *testing.T) {
	f := setup(t, "old")
	f.metrics.err = errors.New("down")
	f.step()
	f.finishRollout()
	f.step()
	f.now = f.now.Add(time.Hour)
	if d := f.step(); d.Annotations[annStable] != "old" || image(d) != "cart:new" {
		t.Fatal("must neither promote nor roll back without metrics")
	}
}

func TestNewLeaderKeepsTheClock(t *testing.T) {
	f := setup(t, "old")
	first := f.step().Annotations[annWatching]
	next := *f.Controller // a second replica shares nothing but the cluster
	f.Controller = &next
	if got := f.step().Annotations[annWatching]; got != first {
		t.Fatalf("start time changed from %s to %s", first, got)
	}
}

func TestFirstReleaseFailsWithoutStable(t *testing.T) {
	f := setup(t, "")
	f.metrics.byHash["new"] = failing
	f.step()
	f.step()
	d := f.step()
	if image(d) != "cart:new" || !strings.HasPrefix(d.Annotations[annResult], "failed new") {
		t.Fatalf("unexpected: %v", d.Annotations)
	}
	ev, _ := f.Client.CoreV1().Events("shop").List(context.Background(), metav1.ListOptions{})
	if len(ev.Items) != 1 {
		t.Fatalf("want one event, got %d", len(ev.Items))
	}
}

func TestLeavesOthersAlone(t *testing.T) {
	for name, change := range map[string]func(*appsv1.Deployment){
		"not opted in":     func(d *appsv1.Deployment) { delete(d.Annotations, annWatch) },
		"paused by person": func(d *appsv1.Deployment) { d.Spec.Paused = true },
		"invalid limits":   func(d *appsv1.Deployment) { d.Annotations[annMaxErrorRate] = "5%" },
		"NaN limit":        func(d *appsv1.Deployment) { d.Annotations[annMaxErrorRate] = "NaN" },
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, "old")
			f.metrics.byHash["new"] = failing
			d := f.get()
			change(d)
			if _, err := f.Client.AppsV1().Deployments("shop").Update(context.Background(), d, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			f.step()
			if d := f.step(); image(d) != "cart:new" || d.Annotations[annWatching] != "" {
				t.Fatalf("changed: %v", d.Annotations)
			}
		})
	}
}
