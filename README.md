# kueuelite

A small job-queueing controller for Kubernetes, plus a simulator for testing scheduling policies against it.

I wanted to understand how batch schedulers like Kueue decide who gets the GPUs when several teams share a cluster, so I built a stripped-down one. Each team gets a quota. Idle quota can be lent to other teams and taken back when its owner needs it. When there isn't enough to go around, jobs get preempted by priority, by reclaiming lent quota, or by weighted fair share (dominant resource fairness).

All of the scheduling logic lives in `engine/`, a plain Go package with no Kubernetes imports, no clock, no goroutines and no I/O. Two things drive it:

- `controller/` watches the Kubernetes API and applies the engine's decisions to real Jobs.
- `sim/` replays a workload trace on a virtual clock and measures what happened.

Both run the exact same engine code, so what the simulator says about a policy holds for the controller too.

## How it works

Jobs are created suspended. kueuelite checks each one against its team's quota. When a Job fits, kueuelite writes an annotation on it and unsuspends it, and the normal Kubernetes scheduler takes it from there. When it has to preempt, it suspends the victim again. The victim's quota stays charged until its pods are actually gone, so the cluster never gets overcommitted while pods are shutting down.

A few details I spent the most time on:

- Each Job is admitted as a gang. All of its pods fit or none of them run.
- After the engine picks preemption victims, it puts back any that turn out not to be needed, so as little work as possible is thrown away.
- A job waiting on preemptions holds its spot. Before I added this, victims released quota one at a time and other jobs grabbed each piece as it freed up. The waiting job never fit, so it kept preempting more. On the test trace that was about 32,000 preemptions. Holding the spot brought it down to about 1,900.
- The controller runs a single goroutine that owns the engine, so the engine needs no locks.

## Simulator results

I generated a 2,000-job trace for three teams whose busy hours peak at different times of day. Job lengths follow a log-normal distribution, and each job asks for 1 to 8 GPUs. Then I replayed the trace under six policies. The fixed-size policies share 48 GPUs, and the autoscaled ones run on 8-GPU nodes that scale between 2 and 10.

| policy | what it means |
|---|---|
| `fifo` | one big first-come-first-served queue, no team boundaries |
| `quota` | each team gets a fixed share and can't use anyone else's |
| `borrow` | teams can borrow idle GPUs and get them reclaimed later |
| `drf` | borrowing, plus weighted fair share (team-a counts double) |
| `reactive` | teams borrow from an autoscaled pool of nodes, added once jobs have waited 2 minutes |
| `predictive` | same, plus a Holt-Winters forecast of demand to add nodes before the peaks |

```
      policy  wait p50  wait p95  wait p99  slowdown  gpu util  preemptions  lost work  makespan  node-hours   jain
        fifo     13.1m    199.7m    295.7m      4.50     86.0%            0       0.0h    105.8h           -  0.970
       quota     15.1m   1440.7m   2316.3m     13.16     82.9%          520     168.1h    122.5h           -  0.927
      borrow      4.6m    810.9m   1934.3m      9.25     95.2%         1889     267.2h    114.5h           -  0.983
         drf     10.5m   1304.1m   2566.1m     15.09     95.3%         2701     369.6h    120.8h           -  0.964
    reactive      0.0m     12.3m     22.6m      1.15     87.9%          219      69.0h    105.8h         689  0.999
  predictive      0.0m     11.3m     21.4m      1.11     81.8%          134      50.3h    105.8h         722  0.999
```

Slowdown is total time from submission to finish divided by the job's runtime, so 1.0 means no delay at all. Lost work is runtime thrown away by preemption, since the simulated jobs don't checkpoint. `jain` is Jain's fairness index over each team's average slowdown, where 1.0 means every team was treated the same.

![GPUs in use by team under each policy](docs/gpu-usage.svg)

This chart shows most of the story. Under `quota`, team-a sits flat at its 24-GPU cap while capacity goes unused, and the other two teams are still working through their backlog long after team-a is done. Under `borrow` and `drf` the stack fills right up to the capacity line. The autoscaled pools follow the daily demand instead of sitting at a fixed size.

![Wait-time percentiles per policy](docs/wait-times.svg)

![Cumulative preemptions per policy](docs/preemptions.svg)

What I took away from it:

- **Fixed quotas hurt everyone.** Idle GPUs in one team can't absorb another team's busy hours, so the slowest 1% of `quota` jobs waited more than a day and a half.
- **Borrowing is the best of the fixed-size options.** It has the shortest median wait, 95% utilization and the best fairness score. The cost is preemptions: about 1,900 of them, or 267 hours of lost work.
- **Plain FIFO has the best tail on fixed capacity**, which surprised me at first. Nothing ever gets preempted and no capacity is walled off. But it gives no isolation at all, so one team's burst delays everyone.
- **DRF is the fairest way to split borrowed capacity by weight**, but on this trace that meant more preemptions than plain borrowing.
- **Autoscaling makes the biggest difference by far.** The p99 wait drops from hours to about 20 minutes. Forecasting trims it a little more and cuts preemptions by more than a third, for about 5% more node-hours. The fixed 48-GPU cluster would cost about 635 node-hours over the same period. The forecast helps less than I expected because the three teams' peaks partly cancel each other out.

To regenerate the table and the charts:

```
make sim
make charts
```

## Running the controller

You need a cluster (kind works fine):

```
kubectl apply -f deploy/crds.yaml -f deploy/rbac.yaml -f deploy/controller.yaml
kubectl apply -f examples/queues.yaml
kubectl apply -f examples/job.yaml
```

A Job opts in with the label `kueuelite.dev/queue: <localqueue>` and has to be created with `spec.suspend: true`. Priority comes from the `kueuelite.dev/priority` annotation (an integer, default 0) rather than from PriorityClass, so it can differ from the pods' own scheduling priority.

The controller serves `/healthz` and Prometheus metrics at `/metrics` on `--metrics-addr` (default `:8080`). Outside a cluster it uses your normal kubeconfig.

`make e2e` spins up a kind cluster on Kubernetes 1.36, deploys everything, and checks that borrowed quota gets reclaimed and higher-priority jobs go first. It skips itself if kind or docker isn't installed.

## Trace format

The simulator reads CSV with a header row, one Job per row. Resource columns are per pod, and `duration_s` is how long the job runs if nothing interrupts it.

```
submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
```

```
kqsim gen -config testdata/gen-default.json > trace.csv
kqsim run -trace trace.csv -config testdata/policies/drf.json
kqsim compare -trace trace.csv testdata/policies/*.json
kqsim charts -trace trace.csv -out docs testdata/policies/*.json
```

## Layout

| path | what's there |
|---|---|
| `engine/` | quotas, cohorts, admission, preemption, fair share |
| `sim/` | event loop, trace I/O, generator, metrics, autoscaler |
| `controller/` | informers, scheduler loop, Job patching, status, metrics |
| `cmd/kqsim`, `cmd/kueuelite` | the simulator CLI and the controller binary |
| `deploy/`, `examples/` | CRDs, RBAC, Deployment, sample queues and a Job |
| `testdata/` | generator configs, policies, and a golden output file |

## Known limitations

- There's no admission webhook, so a labelled Job created unsuspended can start pods for a moment before the controller suspends it.
- Only `batch/v1` Jobs are supported, and the engine only tracks quota. Actually placing pods on nodes is still the Kubernetes scheduler's job.
- There's no leader election, so run exactly one replica.
- Fair-share math uses floats, so simulator output is byte-for-byte reproducible on one platform but not guaranteed to be across CPU architectures.

## Development

```
make check
```

That runs gofmt, go vet, staticcheck, and `go test -race ./...`. The engine tests include a randomized checker that runs 10,000 operations across 20 seeds and verifies the engine's invariants after every step.
