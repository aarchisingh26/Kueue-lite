package sim

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"text/tabwriter"
	"time"

	"kueuelite/engine"
)

type utilization struct {
	last     time.Time
	capacity steps[engine.Vector]
	usage    map[string]engine.Vector
	area     map[string][engine.NumResources]float64
	gpu      map[string]steps[int64]
}

func newUtilization(at time.Time) utilization {
	return utilization{
		last:  at,
		usage: map[string]engine.Vector{},
		area:  map[string][engine.NumResources]float64{},
		gpu:   map[string]steps[int64]{},
	}
}

func (u *utilization) advance(now time.Time) {
	dt := now.Sub(u.last).Seconds()
	u.last = now
	if dt == 0 {
		return
	}
	for q, use := range u.usage {
		a := u.area[q]
		for r := range a {
			a[r] += float64(use[r]) * dt
		}
		u.area[q] = a
	}
}

func (u *utilization) total() engine.Vector {
	var v engine.Vector
	for _, use := range u.usage {
		v = v.Add(use)
	}
	return v
}

func (u *utilization) add(queue string, delta engine.Vector) {
	u.usage[queue] = u.usage[queue].Add(delta)
	st := u.gpu[queue]
	st.set(u.last, u.usage[queue][engine.GPU])
	u.gpu[queue] = st
}

type Utilization struct {
	CPU    float64 `json:"cpu"`
	Memory float64 `json:"memory"`
	GPU    float64 `json:"gpu"`
}

type Stats struct {
	Jobs         int         `json:"jobs"`
	Unfinished   int         `json:"unfinished"`
	WaitP50S     float64     `json:"waitP50S"`
	WaitP95S     float64     `json:"waitP95S"`
	WaitP99S     float64     `json:"waitP99S"`
	MeanSlowdown float64     `json:"meanSlowdown"`
	Utilization  Utilization `json:"utilization"`
	Preemptions  int         `json:"preemptions"`
	LostWorkS    float64     `json:"lostWorkS"`
}

type QueueStats struct {
	Name string `json:"name"`
	Stats
}

type Report struct {
	MakespanS    float64      `json:"makespanS"`
	NodeHours    float64      `json:"nodeHours,omitempty"`
	JainFairness float64      `json:"jainFairness"`
	Total        Stats        `json:"total"`
	Queues       []QueueStats `json:"queues"`
}

func (s *Sim) Report() Report {
	groups := map[string][]*jobState{}
	var all []*jobState
	var end time.Time
	for i := range s.jobs {
		js := &s.jobs[i]
		groups[js.job.Queue] = append(groups[js.job.Queue], js)
		all = append(all, js)
		if js.done && js.finished.After(end) {
			end = js.finished
		}
	}
	makespan := max(end.Sub(start).Seconds(), 0)
	r := Report{MakespanS: round(makespan), Total: s.stats(all, nil, makespan)}
	var slowdowns []float64
	for _, name := range sortedKeys(groups) {
		st := s.stats(groups[name], []string{name}, makespan)
		r.Queues = append(r.Queues, QueueStats{Name: name, Stats: st})
		slowdowns = append(slowdowns, st.MeanSlowdown)
	}
	r.JainFairness = round(jain(slowdowns))
	if s.scaler != nil {
		r.NodeHours = round(s.scaler.billed.integrate(start.Add(time.Duration(makespan*float64(time.Second))), func(n int) float64 { return float64(n) }) / 3600)
	}
	return r
}

func (s *Sim) stats(jobs []*jobState, queues []string, makespan float64) Stats {
	st := Stats{Jobs: len(jobs)}
	var waits []float64
	slowdown := 0.0
	for _, js := range jobs {
		st.Preemptions += js.preemptions
		st.LostWorkS += js.lost.Seconds()
		if !js.done {
			st.Unfinished++
			continue
		}
		waits = append(waits, js.wait.Seconds())
		slowdown += js.finished.Sub(start.Add(js.job.Submit)).Seconds() / js.job.Duration.Seconds()
	}
	slices.Sort(waits)
	st.WaitP50S, st.WaitP95S, st.WaitP99S = percentile(waits, 0.50), percentile(waits, 0.95), percentile(waits, 0.99)
	if len(waits) > 0 {
		st.MeanSlowdown = round(slowdown / float64(len(waits)))
	}
	st.LostWorkS = round(st.LostWorkS)
	st.Utilization = s.utilizationOf(queues, makespan)
	return st
}

func (s *Sim) utilizationOf(queues []string, makespan float64) Utilization {
	if queues == nil {
		queues = sortedKeys(s.util.area)
	}
	var area [engine.NumResources]float64
	for _, q := range queues {
		for r, a := range s.util.area[q] {
			area[r] += a
		}
	}
	end := start.Add(time.Duration(makespan * float64(time.Second)))
	var frac [engine.NumResources]float64
	for r := range frac {
		capArea := s.util.capacity.integrate(end, func(v engine.Vector) float64 { return float64(v[r]) })
		if capArea > 0 {
			frac[r] = round(area[r] / capArea)
		}
	}
	return Utilization{CPU: frac[engine.CPU], Memory: frac[engine.Memory], GPU: frac[engine.GPU]}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return round(sorted[max(i, 0)])
}

func jain(xs []float64) float64 {
	sum, sq := 0.0, 0.0
	for _, x := range xs {
		sum += x
		sq += x * x
	}
	if sq == 0 {
		return 0
	}
	return sum * sum / (float64(len(xs)) * sq)
}

func round(x float64) float64 {
	return math.Round(x*1000) / 1000
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func (r Report) WriteJSON(w io.Writer) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

type NamedReport struct {
	Name   string
	Report Report
}

func WriteComparison(w io.Writer, reports []NamedReport) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "policy\twait p50\twait p95\twait p99\tslowdown\tgpu util\tpreemptions\tlost work\tmakespan\tnode-hours\tjain\t")
	for _, nr := range reports {
		t := nr.Report.Total
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%.2f\t%.1f%%\t%d\t%s\t%s\t%s\t%.3f\t\n",
			nr.Name, minutes(t.WaitP50S), minutes(t.WaitP95S), minutes(t.WaitP99S), t.MeanSlowdown,
			100*t.Utilization.GPU, t.Preemptions, hours(t.LostWorkS), hours(nr.Report.MakespanS), nodeHours(nr.Report.NodeHours), nr.Report.JainFairness)
	}
	return tw.Flush()
}

func minutes(s float64) string {
	return fmt.Sprintf("%.1fm", s/60)
}

func nodeHours(h float64) string {
	if h == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", h)
}

func hours(s float64) string {
	return fmt.Sprintf("%.1fh", s/3600)
}
