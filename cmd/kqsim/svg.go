package main

import (
	"fmt"
	"html"
	"math"
	"strings"
)

const chartStyle = `<style>
svg{--surface:#ffffff;--text:#191919;--muted:#666666;--grid:#ebebeb;--axis:#c4c4c4;
--s1:#257de0;--s2:#f47230;--s3:#00b894;--s4:#f2a600;--s5:#ee7fac;--s6:#008a17;
--r1:#84b9f3;--r2:#338ced;--r3:#1b64be;--r4:#0e3d7e}
@media (prefers-color-scheme:dark){svg{--surface:#191919;--text:#efefef;--muted:#9c9c9c;--grid:#2e2e2e;--axis:#555555;
--s1:#338ced;--s2:#e76624;--s3:#00a888;--s4:#d28e05;--s5:#e24d8b;--s6:#0aac23;
--r1:#1757ac;--r2:#338ced;--r3:#6aabf1;--r4:#b6d5f8}}
text{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,sans-serif;font-size:12px;fill:var(--text)}
.bg{fill:var(--surface)}.m{fill:var(--muted)}.h1{font-size:16px;font-weight:600}.h2{font-size:13px;font-weight:600}
.grid{stroke:var(--grid);stroke-width:1}.axis{stroke:var(--axis);stroke-width:1}
.cap{fill:none;stroke:var(--text);stroke-width:1.5;stroke-linejoin:round}
.range{stroke:var(--axis);stroke-width:2;stroke-linecap:round}.ring{stroke:var(--surface);stroke-width:2}
.f1{fill:var(--s1)}.f2{fill:var(--s2)}.f3{fill:var(--s3)}.f4{fill:var(--s4)}.f5{fill:var(--s5)}.f6{fill:var(--s6)}
.l1{stroke:var(--s1)}.l2{stroke:var(--s2)}.l3{stroke:var(--s3)}.l4{stroke:var(--s4)}.l5{stroke:var(--s5)}.l6{stroke:var(--s6)}
.line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.band{stroke:var(--surface);stroke-width:1.5;stroke-linejoin:round}
.r1{fill:var(--r1)}.r2{fill:var(--r2)}.r3{fill:var(--r3)}.r4{fill:var(--r4)}
</style>`

type canvas struct {
	b    strings.Builder
	w, h float64
}

func newCanvas(w, h float64, label string) *canvas {
	c := &canvas{w: w, h: h}
	fmt.Fprintf(&c.b, `<svg xmlns="http://www.w3.org/2000/svg" width="%g" height="%g" viewBox="0 0 %g %g" role="img" aria-label="%s">`, w, h, w, h, html.EscapeString(label))
	fmt.Fprintf(&c.b, "<title>%s</title>%s", html.EscapeString(label), chartStyle)
	c.rect(0, 0, w, h, 8, "bg")
	return c
}

func (c *canvas) text(x, y float64, class, anchor, s string) {
	fmt.Fprintf(&c.b, `<text x="%.1f" y="%.1f" class="%s" text-anchor="%s">%s</text>`, x, y, class, anchor, html.EscapeString(s))
}

func (c *canvas) line(x1, y1, x2, y2 float64, class string) {
	fmt.Fprintf(&c.b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" class="%s"/>`, x1, y1, x2, y2, class)
}

func (c *canvas) path(d, class string) {
	fmt.Fprintf(&c.b, `<path d="%s" class="%s"/>`, d, class)
}

func (c *canvas) circle(x, y, r float64, class string) {
	fmt.Fprintf(&c.b, `<circle cx="%.1f" cy="%.1f" r="%g" class="%s"/>`, x, y, r, class)
}

func (c *canvas) rect(x, y, w, h, rx float64, class string) {
	fmt.Fprintf(&c.b, `<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%g" class="%s"/>`, x, y, w, h, rx, class)
}

func (c *canvas) String() string {
	return c.b.String() + "</svg>\n"
}

type scale struct {
	d0, d1, r0, r1 float64
	log            bool
}

func (s scale) at(v float64) float64 {
	d0, d1 := s.d0, s.d1
	if s.log {
		v, d0, d1 = math.Log10(math.Max(v, s.d0)), math.Log10(d0), math.Log10(d1)
	}
	return s.r0 + (v-d0)/(d1-d0)*(s.r1-s.r0)
}

func niceTicks(maxValue float64, target int) []float64 {
	raw := maxValue / float64(target)
	mag := math.Pow(10, math.Floor(math.Log10(raw)))
	step := 10 * mag
	for _, m := range []float64{1, 2, 2.5, 5} {
		if m*mag >= raw {
			step = m * mag
			break
		}
	}
	var ticks []float64
	for v := 0.0; v < maxValue+step; v += step {
		ticks = append(ticks, v)
	}
	return ticks
}

type swatch struct {
	class, label string
	rule         bool
}

func (c *canvas) legend(x, y float64, items []swatch) {
	for _, it := range items {
		if it.rule {
			c.line(x, y-4, x+18, y-4, "cap")
		} else {
			c.rect(x, y-10, 12, 12, 3, it.class)
		}
		c.text(x+(map[bool]float64{true: 24, false: 18})[it.rule], y, "", "start", it.label)
		x += 30 + float64(len(it.label))*6.8
	}
}

func polyline(xs, ys []float64) string {
	var b strings.Builder
	for i := range xs {
		cmd := "L"
		if i == 0 {
			cmd = "M"
		}
		fmt.Fprintf(&b, "%s%.1f,%.1f", cmd, xs[i], ys[i])
	}
	return b.String()
}
