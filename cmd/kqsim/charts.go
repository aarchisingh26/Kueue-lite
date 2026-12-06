package main

import (
	"fmt"
	"slices"
	"time"

	"kueuelite/sim"
)

const (
	bucket      = 15 * time.Minute
	usageBucket = time.Hour
)

type policyRun struct {
	name string
	tl   sim.Timeline
}

var policyNotes = map[string]string{
	"fifo":       "one shared FIFO queue",
	"quota":      "fixed per-team quota",
	"borrow":     "quota plus borrowing",
	"drf":        "borrowing plus weighted fair share",
	"reactive":   "autoscaled, reactive",
	"predictive": "autoscaled, forecast-driven",
}

func averageGPUs(points []sim.Point, end, bucket time.Duration) []float64 {
	out := make([]float64, int(end/bucket)+1)
	for i, p := range points {
		until := end
		if i+1 < len(points) {
			until = min(points[i+1].At, end)
		}
		for t := p.At; t < until; {
			b := int(t / bucket)
			next := min(time.Duration(b+1)*bucket, until)
			out[b] += float64(p.GPUs) * float64(next-t) / float64(bucket)
			t = next
		}
	}
	if partial := end % bucket; partial > 0 {
		out[len(out)-1] *= float64(bucket) / float64(partial)
	}
	return out
}

func longest(runs []policyRun) time.Duration {
	var end time.Duration
	for _, r := range runs {
		end = max(end, r.tl.Makespan)
	}
	return end
}

func teamsOf(runs []policyRun) []string {
	var teams []string
	for _, r := range runs {
		for t := range r.tl.Usage {
			if !slices.Contains(teams, t) {
				teams = append(teams, t)
			}
		}
	}
	slices.Sort(teams)
	return teams
}

func usageChart(runs []policyRun) string {
	const width, top, panelH, gutter, margin = 960.0, 84.0, 200.0, 32.0, 24.0
	rows := (len(runs) + 1) / 2
	c := newCanvas(width, top+float64(rows)*panelH+12, "GPUs in use by team over the simulated days, one panel per policy")
	c.text(margin, 30, "h1", "start", "GPUs in use by team")
	c.text(margin, 50, "m", "start", "Hourly averages over the same 2,000-job trace. The thin line is the GPU capacity each policy had available.")
	teams := teamsOf(runs)
	var items []swatch
	for i, t := range teams {
		items = append(items, swatch{class: fmt.Sprintf("f%d", i+1), label: t})
	}
	c.legend(margin, 74, append(items, swatch{label: "capacity", rule: true}))
	end := longest(runs)
	yMax := 0.0
	for _, r := range runs {
		for _, p := range r.tl.Capacity {
			yMax = max(yMax, float64(p.GPUs))
		}
	}
	panelW := (width - 2*margin - gutter) / 2
	for i, r := range runs {
		x := margin + float64(i%2)*(panelW+gutter)
		y := top + float64(i/2)*panelH
		usagePanel(c, r, teams, x, y, panelW, panelH, end, yMax, i/2 == rows-1)
	}
	return c.String()
}

func usagePanel(c *canvas, r policyRun, teams []string, x, y, w, h float64, end time.Duration, yMax float64, xLabels bool) {
	left, plotTop, plotBottom := x+34, y+30, y+h-30
	xs := scale{d0: 0, d1: end.Hours(), r0: left, r1: x + w}
	ticks := niceTicks(yMax, 4)
	ys := scale{d0: 0, d1: ticks[len(ticks)-1], r0: plotBottom, r1: plotTop}
	c.text(x, y+16, "h2", "start", r.name)
	c.text(x+float64(len(r.name))*8+10, y+16, "m", "start", policyNotes[r.name])
	for _, t := range ticks {
		c.line(left, ys.at(t), x+w, ys.at(t), "grid")
		c.text(left-6, ys.at(t)+4, "m", "end", fmt.Sprintf("%.0f", t))
	}
	for d := 0.0; d <= end.Hours(); d += 24 {
		c.line(xs.at(d), plotBottom, xs.at(d), plotBottom+4, "axis")
		if xLabels {
			c.text(xs.at(d), plotBottom+18, "m", "middle", fmt.Sprintf("%.0fh", d))
		}
	}
	stackBands(c, r, teams, xs, ys, end)
	c.path(bucketLine(averageGPUs(r.tl.Capacity, r.tl.Makespan, usageBucket), xs, ys), "cap")
}

func stackBands(c *canvas, r policyRun, teams []string, xs, ys scale, end time.Duration) {
	base := make([]float64, int(end/usageBucket)+1)
	for ti, team := range teams {
		avg := averageGPUs(r.tl.Usage[team], r.tl.Makespan, usageBucket)
		var topX, topY, botX, botY []float64
		for i := range avg {
			hx := xs.at(bucketCenter(i))
			topX, topY = append(topX, hx), append(topY, ys.at(base[i]+avg[i]))
			botX, botY = append(botX, hx), append(botY, ys.at(base[i]))
			base[i] += avg[i]
		}
		slices.Reverse(botX)
		slices.Reverse(botY)
		c.path(polyline(append(topX, botX...), append(topY, botY...))+"Z", fmt.Sprintf("band f%d", ti+1))
	}
}

func bucketCenter(i int) float64 {
	return (time.Duration(i)*usageBucket + usageBucket/2).Hours()
}

func bucketLine(avg []float64, xs, ys scale) string {
	px, py := make([]float64, len(avg)), make([]float64, len(avg))
	for i, v := range avg {
		px[i], py[i] = xs.at(bucketCenter(i)), ys.at(v)
	}
	return polyline(px, py)
}
