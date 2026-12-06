package sim

import (
	"bytes"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"kueuelite/engine"
)

func gpuQueue(gpus int64, within engine.WithinQueuePolicy) engine.ClusterQueue {
	return engine.ClusterQueue{
		Name:       "team",
		Nominal:    engine.Vector{0, 0, gpus},
		Weight:     1,
		Preemption: engine.PreemptionPolicy{WithinQueue: within},
	}
}

func mustTrace(t *testing.T, csv string) []Job {
	t.Helper()
	jobs, err := ReadTrace(strings.NewReader(csv))
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func mustRun(t *testing.T, cfg Config, jobs []Job) *Sim {
	t.Helper()
	s, err := New(cfg, jobs)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Run(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHandComputedWaits(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,10,team,0,1,0,0,4
0,5,team,0,2,0,0,1
1,5,team,0,1,0,0,2
12,3,team,0,1,0,0,1
`)
	s := mustRun(t, Config{ClusterQueues: []engine.ClusterQueue{gpuQueue(4, engine.WithinQueueNever)}}, jobs)
	want := []struct{ wait, finished time.Duration }{
		{0, 10 * time.Second},
		{10 * time.Second, 15 * time.Second},
		{9 * time.Second, 15 * time.Second},
		{3 * time.Second, 18 * time.Second},
	}
	for i, w := range want {
		js := s.jobs[i]
		if js.wait != w.wait || js.finished.Sub(start) != w.finished {
			t.Errorf("job %d: got wait %s finished %s, want %s and %s", i, js.wait, js.finished.Sub(start), w.wait, w.finished)
		}
	}
	r := s.Report()
	if r.MakespanS != 18 || r.Total.WaitP50S != 3 || r.Total.WaitP99S != 10 {
		t.Errorf("got makespan %v p50 %v p99 %v, want 18, 3 and 10", r.MakespanS, r.Total.WaitP50S, r.Total.WaitP99S)
	}
}

func TestStaleCompletionIgnored(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,10,team,0,1,0,0,4
3,5,team,10,1,0,0,4
`)
	cfg := Config{EvictionDelay: 2 * time.Second, ClusterQueues: []engine.ClusterQueue{gpuQueue(4, engine.WithinQueueLowerPriority)}}
	s := mustRun(t, cfg, jobs)
	low, high := s.jobs[0], s.jobs[1]
	if got := high.finished.Sub(start); got != 10*time.Second {
		t.Errorf("high: got finished %s, want 10s", got)
	}
	if got := low.finished.Sub(start); got != 20*time.Second {
		t.Errorf("low: got finished %s, want 20s because its first completion was stale", got)
	}
	if low.gen != 1 || low.preemptions != 1 || low.lost != 3*time.Second || low.wait != 5*time.Second {
		t.Errorf("low: got gen %d preemptions %d lost %s wait %s, want 1, 1, 3s and 5s", low.gen, low.preemptions, low.lost, low.wait)
	}
}

func TestCheckpointLimitsLostWork(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,100,team,0,1,0,0,4
25,10,team,10,1,0,0,4
`)
	cfg := Config{CheckpointInterval: 10 * time.Second, ClusterQueues: []engine.ClusterQueue{gpuQueue(4, engine.WithinQueueLowerPriority)}}
	s := mustRun(t, cfg, jobs)
	low := s.jobs[0]
	if low.lost != 5*time.Second || low.finished.Sub(start) != 115*time.Second {
		t.Errorf("got lost %s finished %s, want 5s and 115s", low.lost, low.finished.Sub(start))
	}
}

func loadTestdata(t *testing.T, policy string) (Config, []Job) {
	t.Helper()
	tf, err := os.Open("../testdata/small.csv")
	if err != nil {
		t.Fatal(err)
	}
	defer tf.Close()
	jobs, err := ReadTrace(tf)
	if err != nil {
		t.Fatal(err)
	}
	cf, err := os.Open("../testdata/policies/" + policy + ".json")
	if err != nil {
		t.Fatal(err)
	}
	defer cf.Close()
	cfg, err := ParseConfig(cf)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, jobs
}

func reportJSON(t *testing.T, cfg Config, jobs []Job) []byte {
	t.Helper()
	r, err := Run(cfg, jobs)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := r.WriteJSON(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDeterminism(t *testing.T) {
	for _, policy := range []string{"fifo", "quota", "borrow", "drf", "reactive", "predictive"} {
		t.Run(policy, func(t *testing.T) {
			cfg, jobs := loadTestdata(t, policy)
			first, second := reportJSON(t, cfg, jobs), reportJSON(t, cfg, jobs)
			if !bytes.Equal(first, second) {
				t.Errorf("got differing output across runs:\n%s\nwant identical to:\n%s", second, first)
			}
		})
	}
}

func TestGolden(t *testing.T) {
	cfg, jobs := loadTestdata(t, "drf")
	want, err := os.ReadFile("../testdata/golden/small.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := reportJSON(t, cfg, jobs); !bytes.Equal(got, want) {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestTraceRoundTrip(t *testing.T) {
	cfg, err := ParseGenConfig(strings.NewReader(`{"seed": 3, "jobs": 50, "teams": [
		{"name": "x", "ratePerHour": 5, "diurnalAmplitude": 0.5, "durationMedian": "10m", "durationSigma": 1,
		 "gpuWeights": [1, 1, 1, 1], "priorities": [0, 10], "cpuMilliPerGPU": 1000, "memoryBytesPerGPU": 1024}]}`))
	if err != nil {
		t.Fatal(err)
	}
	jobs := Generate(cfg)
	var buf bytes.Buffer
	if err := WriteTrace(&buf, jobs); err != nil {
		t.Fatal(err)
	}
	got := mustTrace(t, buf.String())
	if !reflect.DeepEqual(got, jobs) {
		t.Errorf("got %+v, want %+v", got[0], jobs[0])
	}
	if !reflect.DeepEqual(Generate(cfg), jobs) {
		t.Errorf("got a different trace for the same seed, want identical")
	}
}

func TestTraceErrors(t *testing.T) {
	tests := map[string]string{
		"bad header":    "submit,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu\n",
		"zero duration": "submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu\n0,0,q,0,1,0,0,1\n",
		"not a number":  "submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu\nx,1,q,0,1,0,0,1\n",
		"missing field": "submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu\n0,1,q,0,1,0,0\n",
	}
	for name, csv := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadTrace(strings.NewReader(csv)); err == nil {
				t.Errorf("got nil error, want error")
			}
		})
	}
}

func TestConfigErrors(t *testing.T) {
	tests := map[string]string{
		"unknown field":  `{"bogus": 1}`,
		"bad duration":   `{"evictionDelay": "soon"}`,
		"bad preemption": `{"clusterQueues": [{"name": "q", "preemption": {"withinQueue": "Sometimes"}}]}`,
	}
	for name, js := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseConfig(strings.NewReader(js)); err == nil {
				t.Errorf("got nil error, want error")
			}
		})
	}
}

func TestTimelineRecordsUsageAndPreemptions(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,10,team,0,1,0,0,4
3,5,team,10,1,0,0,4
`)
	cfg := Config{EvictionDelay: 2 * time.Second, ClusterQueues: []engine.ClusterQueue{gpuQueue(4, engine.WithinQueueLowerPriority)}}
	tl := mustRun(t, cfg, jobs).Timeline()
	want := []Point{{0, 4}, {5 * time.Second, 4}, {10 * time.Second, 4}, {20 * time.Second, 0}}
	if !reflect.DeepEqual(tl.Usage["team"], want) {
		t.Errorf("got usage %v, want %v", tl.Usage["team"], want)
	}
	if !reflect.DeepEqual(tl.Preemptions, []time.Duration{3 * time.Second}) {
		t.Errorf("got preemptions %v, want [3s]", tl.Preemptions)
	}
	if tl.Makespan != 20*time.Second || len(tl.Waits) != 2 {
		t.Errorf("got makespan %s and %d waits, want 20s and 2", tl.Makespan, len(tl.Waits))
	}
}
