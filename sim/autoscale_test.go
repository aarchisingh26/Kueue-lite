package sim

import (
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"kueuelite/engine"
)

func scaledConfig(predictive bool) Config {
	return Config{
		ClusterQueues: []engine.ClusterQueue{
			{Name: "pool", Cohort: "c", Weight: 1},
			{Name: "team", Cohort: "c", Weight: 1, BorrowingLimit: engine.UnlimitedVector()},
		},
		Autoscaler: &Autoscaler{
			Predictive:     predictive,
			Queue:          "pool",
			NodeShape:      engine.Vector{0, 0, 4},
			MinNodes:       1,
			MaxNodes:       3,
			ScaleUpDelay:   2 * time.Minute,
			ScaleDownDelay: 10 * time.Minute,
			ProvisionDelay: 5 * time.Minute,
		},
	}
}

func TestReactiveScaleUpAndDown(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,1800,team,0,2,0,0,4
7200,60,team,0,1,0,0,4
`)
	s := mustRun(t, scaledConfig(false), jobs)
	if want := 7 * time.Minute; s.jobs[0].wait != want {
		t.Errorf("got wait %s, want %s (scale-up delay plus provisioning)", s.jobs[0].wait, want)
	}
	if s.jobs[1].wait != 0 {
		t.Errorf("got second job wait %s, want 0 on the remaining node", s.jobs[1].wait)
	}
	want := steps[int]{
		{at: start, value: 1},
		{at: start.Add(2 * time.Minute), value: 2},
		{at: start.Add(47 * time.Minute), value: 1},
	}
	if !reflect.DeepEqual(s.scaler.billed, want) {
		t.Errorf("got billed nodes %v, want %v", s.scaler.billed, want)
	}
	if got, want := s.Report().NodeHours, round((2+45*2+74)/60.0); got != want {
		t.Errorf("got %v node-hours, want %v", got, want)
	}
}

func TestScaleUpCappedAtMaxNodes(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,600,team,0,1,0,0,4
0,600,team,0,1,0,0,4
0,600,team,0,1,0,0,4
0,600,team,0,1,0,0,4
`)
	s := mustRun(t, scaledConfig(false), jobs)
	for _, st := range s.scaler.billed {
		if st.value > 3 {
			t.Fatalf("got %d billed nodes at %s, want at most 3", st.value, st.at.Sub(start))
		}
	}
	if got := s.jobs[3].finished.Sub(start); got != 20*time.Minute {
		t.Errorf("got last job finished at %s, want 20m once the first job frees its node", got)
	}
}

func TestUnschedulableJobDoesNotTickForever(t *testing.T) {
	jobs := mustTrace(t, `submit_s,duration_s,queue,priority,pods,cpu_milli,memory_bytes,gpu
0,60,team,0,1,0,0,16
`)
	s := mustRun(t, scaledConfig(false), jobs)
	if r := s.Report(); r.Total.Unfinished != 1 {
		t.Errorf("got %d unfinished, want 1", r.Total.Unfinished)
	}
}

func TestHoltWintersLearnsSeason(t *testing.T) {
	h := holtWinters{period: 24}
	signal := func(i int) float64 { return 40 + 20*math.Sin(2*math.Pi*float64(i)/24) }
	for i := range 24 * 6 {
		h.observe(signal(i))
	}
	for ahead := 1; ahead <= 3; ahead++ {
		want := signal(24*6 - 1 + ahead)
		if got := h.predict(ahead); math.Abs(got-want) > 2 {
			t.Errorf("%d ahead: got %.2f, want %.2f within 2", ahead, got, want)
		}
	}
}

func TestPredictiveProvisionsBeforeDemand(t *testing.T) {
	sc := &scaler{cfg: *scaledConfig(true).Autoscaler, forecast: holtWinters{period: 4}}
	for range 3 {
		for _, gpus := range []float64{0, 0, 0, 12} {
			sc.forecast.observe(gpus)
		}
	}
	for range 3 {
		sc.forecast.observe(0)
	}
	if got := sc.forecastNodes(); got < 2 {
		t.Errorf("got %d forecast nodes before the recurring peak, want at least 2", got)
	}
}

func TestStepsIntegrate(t *testing.T) {
	var s steps[int]
	s.set(start, 1)
	s.set(start.Add(time.Hour), 3)
	s.set(start.Add(time.Hour), 2)
	s.set(start.Add(3*time.Hour), 5)
	got := s.integrate(start.Add(2*time.Hour), func(n int) float64 { return float64(n) })
	if want := 3600.0*1 + 3600*2; got != want {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestAutoscalerConfigErrors(t *testing.T) {
	tests := map[string]string{
		"unknown mode":  `{"clusterQueues": [{"name": "pool"}], "autoscaler": {"mode": "magic", "queue": "pool", "nodeShape": {"gpu": 8}, "maxNodes": 2}}`,
		"unknown queue": `{"clusterQueues": [{"name": "pool"}], "autoscaler": {"mode": "reactive", "queue": "nope", "nodeShape": {"gpu": 8}, "maxNodes": 2}}`,
		"no gpus":       `{"clusterQueues": [{"name": "pool"}], "autoscaler": {"mode": "reactive", "queue": "pool", "maxNodes": 2}}`,
		"min over max":  `{"clusterQueues": [{"name": "pool"}], "autoscaler": {"mode": "reactive", "queue": "pool", "nodeShape": {"gpu": 8}, "minNodes": 3, "maxNodes": 2}}`,
	}
	for name, js := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseConfig(strings.NewReader(js)); err == nil {
				t.Errorf("got nil error, want error")
			}
		})
	}
}

func TestPredictiveBeatsReactiveOnDiurnalTrace(t *testing.T) {
	f, err := os.Open("../testdata/gen-default.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gen, err := ParseGenConfig(f)
	if err != nil {
		t.Fatal(err)
	}
	jobs := Generate(gen)
	reports := map[string]Report{}
	for _, policy := range []string{"reactive", "predictive"} {
		cfg, _ := loadTestdata(t, policy)
		r, err := Run(cfg, jobs)
		if err != nil {
			t.Fatal(err)
		}
		reports[policy] = r
	}
	reactive, predictive := reports["reactive"], reports["predictive"]
	if predictive.Total.WaitP95S >= reactive.Total.WaitP95S {
		t.Errorf("got predictive p95 wait %vs, want below reactive %vs", predictive.Total.WaitP95S, reactive.Total.WaitP95S)
	}
	if predictive.NodeHours > 1.1*reactive.NodeHours {
		t.Errorf("got predictive %v node-hours, want within 10%% of reactive %v", predictive.NodeHours, reactive.NodeHours)
	}
}
