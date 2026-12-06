package main

import (
	"encoding/xml"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"kueuelite/sim"
)

func TestAverageGPUs(t *testing.T) {
	points := []sim.Point{{At: 0, GPUs: 4}, {At: 30 * time.Minute, GPUs: 8}, {At: 90 * time.Minute, GPUs: 0}}
	got := averageGPUs(points, 2*time.Hour, time.Hour)
	want := []float64{6, 4, 0}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestAverageGPUsScalesPartialLastBucket(t *testing.T) {
	got := averageGPUs([]sim.Point{{At: 0, GPUs: 8}}, 90*time.Minute, time.Hour)
	if want := []float64{8, 8}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestNiceTicks(t *testing.T) {
	tests := []struct {
		max  float64
		want []float64
	}{
		{80, []float64{0, 20, 40, 60, 80}},
		{2701, []float64{0, 1000, 2000, 3000}},
		{48, []float64{0, 20, 40, 60}},
	}
	for _, tc := range tests {
		if got := niceTicks(tc.max, 4); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("niceTicks(%v): got %v, want %v", tc.max, got, tc.want)
		}
	}
}

func TestFormatting(t *testing.T) {
	tests := []struct{ got, want string }{
		{thousands(0), "0"},
		{thousands(2701), "2,701"},
		{thousands(1234567), "1,234,567"},
		{shortDuration(30 * time.Second), "30s"},
		{shortDuration(4*time.Minute + 36*time.Second), "4.6m"},
		{shortDuration(38*time.Hour + 36*time.Minute), "38.6h"},
		{shortDuration(72 * time.Hour), "3.0d"},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

func TestChartsAreWellFormedSVG(t *testing.T) {
	tl := sim.Timeline{
		Makespan:    3 * time.Hour,
		Capacity:    []sim.Point{{At: 0, GPUs: 16}},
		Usage:       map[string][]sim.Point{"team-a": {{At: 0, GPUs: 8}}, "team-b": {{At: time.Hour, GPUs: 4}}},
		Preemptions: []time.Duration{time.Hour, 2 * time.Hour},
		Waits:       []time.Duration{0, time.Minute, time.Hour},
	}
	runs := []policyRun{{name: "a & b", tl: tl}, {name: "quota", tl: tl}}
	for name, svg := range map[string]string{"usage": usageChart(runs), "waits": waitChart(runs), "preemptions": preemptionChart(runs)} {
		t.Run(name, func(t *testing.T) {
			dec := xml.NewDecoder(strings.NewReader(svg))
			for {
				_, err := dec.Token()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("got invalid XML: %v", err)
				}
			}
			if !strings.Contains(svg, "a &amp; b") {
				t.Errorf("got unescaped policy name, want it escaped")
			}
		})
	}
}
