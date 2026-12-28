# Rollwatch

[![ci](https://github.com/NavaneethPuklath/rollwatch/actions/workflows/ci.yml/badge.svg)](https://github.com/NavaneethPuklath/rollwatch/actions/workflows/ci.yml)

Rollwatch is a Kubernetes controller, written in Go, that watches every new version of a Deployment and rolls back the bad ones.

Kubernetes stops a rollout when pods fail their probes. It does not notice a version that starts normally and then returns errors or answers slowly. Rollwatch checks the traffic of the new version in Prometheus while the rollout is still going on.

## What it decides

| What it sees | What it does |
|---|---|
| Crash loop, missing image or bad container config | Rolls back |
| Too many errors, or p95 latency too high, on the new version only | Rolls back |
| The old version is failing in the same way | Pauses the rollout, because the release is not the cause |
| Rollout not complete before the deadline | Rolls back |
| Prometheus is down, or there is too little traffic | Holds: no promotion and no rollback |
| Healthy for the whole observation time | Promotes, and this becomes the version to restore |

After a rollback it saves an incident report in a ConfigMap: the reason, traffic of both versions, pod states, warning events and the last log lines, with common secret formats removed.

## Test results

Every push creates 3-node Kubernetes 1.35 and 1.37 clusters in GitHub Actions and runs [`test/e2e.sh`](test/e2e.sh) on them. A demo service gets about 40 requests per second while versions are released. Lowest and highest values from 28 December 2026, over two runs on each Kubernetes version:

| Release | Outcome | Time to decide | Failed requests |
|---|---|---|---|
| 30% of requests fail, probes pass | Rolled back | 11 s | 2.4% to 4.2% |
| 600 ms slower, probes pass | Rolled back | 11 to 13 s | 0.2% to 0.5% |
| Crashes at startup | Rolled back | 4 to 11 s | 0 |
| Image does not exist | Rolled back | 16 s | 0 |
| 30% of requests fail, and the leading Rollwatch pod is killed | Rolled back by the new leader | 16 to 21 s | 3.9% to 5.2% |
| Healthy | Promoted | 75 to 76 s | not measured |
| Healthy, but a service it depends on is down | Paused, then promoted after recovery | | |
| Healthy, but Prometheus is down | Held, then promoted once metrics returned | | |

The failed share covers the time from the release until just after the rollback. The demo service is small and its faults are obvious, so expect slower decisions with less traffic or subtler problems. An early run of the outage test failed: leftover errors in the metrics window got a healthy release blamed. Rollwatch now waits for the window to clear before it judges again.

## Try it

You need Docker, [kind](https://kind.sigs.k8s.io/) and kubectl. The test script also needs jq.

```bash
git clone https://github.com/NavaneethPuklath/rollwatch.git
cd rollwatch
docker build --target rollwatch -t rollwatch:dev .
docker build --target demo -t rollwatch-demo:dev .
kind create cluster --name rollwatch --config test/kind.yaml
kind load docker-image rollwatch:dev rollwatch-demo:dev --name rollwatch
kubectl apply -f deploy/prometheus.yaml -f deploy/rollwatch.yaml -f deploy/demo.yaml
```

Wait about two minutes for the first version to be promoted. Then release a version where 30% of requests fail, and watch it being undone:

```bash
kubectl -n shop set env deployment/cart ERROR_RATE=0.3
kubectl -n shop get events --watch
kubectl -n rollwatch get configmap -l app.kubernetes.io/managed-by=rollwatch -o yaml
```

## Use it on a Deployment

Add annotations to the Deployment. Only the first one is required.

| Annotation | Default | Meaning |
|---|---|---|
| `rollwatch/watch: "true"` | off | Opt in |
| `rollwatch/max-error-rate` | `0.05` | Highest share of 5xx responses |
| `rollwatch/max-p95` | off | Highest p95 latency, such as `300ms` |
| `rollwatch/min-requests` | `50` | Requests needed in the last minute before traffic is judged. `0` turns off traffic checks |
| `rollwatch/observe` | `1m` | Healthy time needed after the rollout completes |
| `rollwatch/deadline` | `10m` | Longest time a rollout may take |

Prometheus must have `http_requests_total` (with a `code` label) and `http_request_duration_seconds` (a histogram), both labelled with `namespace` and `pod_template_hash`. [`deploy/prometheus.yaml`](deploy/prometheus.yaml) shows the relabelling, and alert rules for Rollwatch itself. Set `minReadySeconds` so that the first new pod gets some traffic before the rollout moves on.

## Design choices

- **State lives on the Deployment.** Two replicas run, and one leads. Progress is kept in annotations, so a new leader carries on without starting the clock again.
- **One write per decision.** The restored version and the reason are saved in the same update. Kubernetes rejects that update if anyone changed the Deployment in the meantime, so Rollwatch cannot overwrite a newer release.
- **Missing data is not good news.** Without metrics nothing is promoted, and nothing is rolled back for traffic reasons.
- **AI explains, it does not decide.** With `-ai-summary` and an `ANTHROPIC_API_KEY`, Claude adds a short explanation to the saved report. The rollback has already happened by then. This is off by default, because it sends the redacted report to the Claude API.

## Limits

- Tested on kind clusters in GitHub Actions, never in production or on a managed cloud cluster.
- The AI summary is tested against a local stub, not the live API.
- It restores the pod template only. Changes to ConfigMaps, Secrets or a database are not undone.
- The comparison with the old version needs both versions to be running. A shared outage that starts after the rollout has finished, or in the few seconds when only the new version is over its limit, can still cause a rollback.
- If a GitOps tool manages the Deployment, it may apply the bad version again. Revert the change there too.
- Redaction covers common secret formats, not all of them.
- Rollwatch can update any Deployment in the cluster. Use a Role for each namespace if that is too much access.

Built with Claude Code. MIT license.
