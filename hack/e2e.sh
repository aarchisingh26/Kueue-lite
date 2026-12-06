#!/usr/bin/env bash
set -euo pipefail

CLUSTER=kueuelite-e2e
ROOT=$(cd "$(dirname "$0")/.." && pwd)

skip() {
  echo "e2e: skipped: $1"
  exit 0
}

for tool in kind docker kubectl go; do
  command -v "$tool" >/dev/null 2>&1 || skip "$tool not found"
done
docker info >/dev/null 2>&1 || skip "docker daemon not reachable"

WORK=$(mktemp -d)
cleanup() {
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

dump() {
  kubectl get clusterqueues,jobs -A -o wide || true
  kubectl -n kueuelite-system logs deploy/kueuelite --tail=200 || true
}

fail() {
  echo "e2e: FAIL: $1"
  dump
  exit 1
}

suspend_of() {
  kubectl -n "$1" get job "$2" -o jsonpath='{.spec.suspend}'
}

is_admitted() {
  [ "$(suspend_of "$1" "$2")" = "false" ]
}

is_reclaimed() {
  [ "$(suspend_of "$1" "$2")" = "true" ] &&
    [ -n "$(kubectl -n "$1" get job "$2" -o jsonpath='{.metadata.annotations.kueuelite\.dev/admitted}')" ]
}

wait_for() {
  local what=$1
  shift
  for _ in $(seq 1 180); do
    if "$@"; then
      return 0
    fi
    sleep 1
  done
  fail "timed out waiting for $what"
}

queue() {
  kubectl apply -f - <<YAML
apiVersion: kueuelite.dev/v1alpha1
kind: ClusterQueue
metadata:
  name: $1
spec:
  cohort: e2e
  nominal: { cpu: 300m, memory: 1Gi }
  preemption: { withinQueue: LowerPriority, reclaimWithinCohort: Any }
---
apiVersion: v1
kind: Namespace
metadata:
  name: $1
---
apiVersion: kueuelite.dev/v1alpha1
kind: LocalQueue
metadata:
  namespace: $1
  name: default
spec:
  clusterQueue: $1
YAML
}

job() {
  kubectl apply -f - <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  namespace: $1
  name: $2
  labels: { kueuelite.dev/queue: default }
  annotations: { kueuelite.dev/priority: "$4" }
spec:
  suspend: true
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      terminationGracePeriodSeconds: 1
      containers:
        - name: main
          image: busybox:1.37
          command: [sleep, "$5"]
          resources:
            requests: { cpu: $3, memory: 64Mi }
YAML
}

cd "$ROOT"
kind create cluster --name "$CLUSTER" --wait 180s
server=$(kubectl version -o json | sed -n 's/.*"gitVersion": *"\(v[0-9.]*\).*/\1/p' | tail -1)
case "$server" in
  v1.36.*) ;;
  *) fail "kind node runs Kubernetes $server, want v1.36.x" ;;
esac

arch=$(docker version -f '{{.Server.Arch}}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -o "$WORK/kueuelite" ./cmd/kueuelite
docker build -q -t kueuelite:dev -f - "$WORK" <<'DOCKERFILE'
FROM gcr.io/distroless/static:nonroot
COPY kueuelite /kueuelite
ENTRYPOINT ["/kueuelite"]
DOCKERFILE
kind load docker-image kueuelite:dev --name "$CLUSTER"

kubectl apply -f deploy/crds.yaml
kubectl wait --for condition=established --timeout=60s crd/clusterqueues.kueuelite.dev crd/localqueues.kueuelite.dev
kubectl apply -f deploy/rbac.yaml -f deploy/controller.yaml
kubectl -n kueuelite-system rollout status deploy/kueuelite --timeout=180s

for q in team-a team-b team-c; do
  queue "$q"
done

job team-b b-borrow 500m 0 600
wait_for "b-borrow admitted while borrowing" is_admitted team-b b-borrow
job team-c c-hold 300m 0 600
wait_for "c-hold admitted" is_admitted team-c c-hold

job team-a a-first 300m 10 45
wait_for "b-borrow reclaimed" is_reclaimed team-b b-borrow
wait_for "a-first admitted after reclaim" is_admitted team-a a-first

job team-c c-fill 300m 0 600
wait_for "c-fill admitted into the reclaimed room" is_admitted team-c c-fill
job team-a a-low 300m 0 600
sleep 2
job team-a a-high 300m 5 600
wait_for "a-high admitted when a-first completes" is_admitted team-a a-high
[ "$(suspend_of team-a a-low)" = "true" ] || fail "a-low admitted before or with a-high"
[ "$(suspend_of team-b b-borrow)" = "true" ] || fail "b-borrow readmitted while the cohort is full"

echo "e2e: PASS"
