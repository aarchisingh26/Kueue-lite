package main

import (
	"cmp"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

var percentiles = []float64{0.50, 0.90, 0.95, 0.99}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[max(int(math.Ceil(p*float64(len(sorted))))-1, 0)]
}

func shortDuration(d time.Duration) string {
	switch m := d.Minutes(); {
	case m < 1:
		return fmt.Sprintf("%.0fs", d.Seconds())
	case m < 10:
		return fmt.Sprintf("%.1fm", m)
	case m < 120:
		return fmt.Sprintf("%.0fm", m)
	case m < 48*60:
		return fmt.Sprintf("%.1fh", d.Hours())
	}
	return fmt.Sprintf("%.1fd", d.Hours()/24)
}

func waitChart(runs []policyRun) string {
	const width, top, rowH, margin, labelW, notesW = 960.0, 96.0, 40.0, 24.0, 96.0, 190.0
	c := newCanvas(width, top+float64(len(runs))*rowH+44, "Wait-time percentiles per policy on a log scale")
	c.text(margin, 30, "h1", "start", "How long jobs wait to start")
	c.text(margin, 50, "m", "start", "Percentiles of queueing time per policy, log scale. Waits under 6 seconds sit on the left edge.")
	c.legend(margin, 78, []swatch{{class: "r1", label: "p50"}, {class: "r2", label: "p90"}, {class: "r3", label: "p95"}, {class: "r4", label: "p99"}})
	xs := scale{d0: 0.1, d1: 4320, r0: margin + labelW, r1: width - margin - notesW, log: true}
	bottom := top + float64(len(runs))*rowH
	ticks := map[float64]string{0.1: "0", 1: "1m", 10: "10m", 60: "1h", 600: "10h", 4320: "3d"}
	for _, v := range []float64{0.1, 1, 10, 60, 600, 4320} {
		c.line(xs.at(v), top-8, xs.at(v), bottom, "grid")
		c.text(xs.at(v), bottom+18, "m", "middle", ticks[v])
	}
	for i, r := range runs {
		waitRow(c, r, xs, top+float64(i)*rowH+rowH/2, margin)
	}
	return c.String()
}

func waitRow(c *canvas, r policyRun, xs scale, y, margin float64) {
	waits := slices.Clone(r.tl.Waits)
	slices.Sort(waits)
	c.text(margin, y+4, "h2", "start", r.name)
	vals := make([]time.Duration, len(percentiles))
	for i, p := range percentiles {
		vals[i] = percentile(waits, p)
	}
	at := func(d time.Duration) float64 { return xs.at(math.Max(d.Minutes(), 0.1)) }
	c.line(at(vals[0]), y, at(vals[len(vals)-1]), y, "range")
	for i, v := range vals {
		c.circle(at(v), y, 6, fmt.Sprintf("r%d ring", i+1))
	}
	label := fmt.Sprintf("p50 %s · p99 %s", shortDuration(vals[0]), shortDuration(vals[len(vals)-1]))
	c.text(xs.r1+16, y+4, "m", "start", label)
}

func preemptionChart(runs []policyRun) string {
	const width, height, top, margin, right = 960.0, 380.0, 96.0, 24.0, 150.0
	c := newCanvas(width, height, "Cumulative preemptions over the simulated days per policy")
	c.text(margin, 30, "h1", "start", "Preemptions over time")
	c.text(margin, 50, "m", "start", "Running total of jobs stopped to make room for others. Each one discards the work done since it started.")
	var items []swatch
	for i, r := range runs {
		items = append(items, swatch{class: fmt.Sprintf("f%d", i+1), label: r.name})
	}
	c.legend(margin, 78, items)
	end, most := longest(runs), 1
	for _, r := range runs {
		most = max(most, len(r.tl.Preemptions))
	}
	ticks := niceTicks(float64(most), 4)
	left, bottom := margin+44, height-40
	xs := scale{d0: 0, d1: end.Hours(), r0: left, r1: width - right}
	ys := scale{d0: 0, d1: ticks[len(ticks)-1], r0: bottom, r1: top + 10}
	for _, t := range ticks {
		c.line(left, ys.at(t), xs.r1, ys.at(t), "grid")
		c.text(left-6, ys.at(t)+4, "m", "end", thousands(int(t)))
	}
	for d := 0.0; d <= end.Hours(); d += 24 {
		c.text(xs.at(d), bottom+18, "m", "middle", fmt.Sprintf("%.0fh", d))
	}
	ends := make([]float64, len(runs))
	for i, r := range runs {
		ends[i] = cumulativeLine(c, r, i+1, xs, ys, end)
	}
	endLabels(c, runs, ends, xs.r1+8)
	return c.String()
}

func cumulativeLine(c *canvas, r policyRun, slot int, xs, ys scale, end time.Duration) float64 {
	times := slices.Clone(r.tl.Preemptions)
	slices.Sort(times)
	var px, py []float64
	n := 0
	for t := time.Duration(0); t <= end+bucket; t += bucket {
		for n < len(times) && times[n] <= t {
			n++
		}
		px, py = append(px, xs.at(min(t, end).Hours())), append(py, ys.at(float64(n)))
	}
	c.path(polyline(px, py), fmt.Sprintf("line l%d", slot))
	return py[len(py)-1]
}

func endLabels(c *canvas, runs []policyRun, ends []float64, x float64) {
	order := make([]int, len(runs))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return cmp.Compare(ends[a], ends[b]) })
	ys := make([]float64, len(runs))
	for k, i := range order {
		ys[i] = ends[i]
		if k > 0 && ys[i] < ys[order[k-1]]+14 {
			ys[i] = ys[order[k-1]] + 14
		}
	}
	for i, r := range runs {
		c.text(x, ys[i]+4, "", "start", fmt.Sprintf("%s %s", r.name, thousands(len(r.tl.Preemptions))))
	}
}

func thousands(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func writeCharts(dir string, runs []policyRun) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	files := map[string]string{
		"gpu-usage.svg":   usageChart(runs),
		"wait-times.svg":  waitChart(runs),
		"preemptions.svg": preemptionChart(runs),
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.TrimLeft(body, "\n")), 0o644); err != nil {
			return err
		}
	}
	return nil
}
