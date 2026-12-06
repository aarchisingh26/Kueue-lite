package sim

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"time"

	"kueuelite/engine"
)

var gpuChoices = [4]int64{1, 2, 4, 8}

type GenConfig struct {
	Seed  uint64    `json:"seed"`
	Jobs  int       `json:"jobs"`
	Teams []TeamGen `json:"teams"`
}

type TeamGen struct {
	Name              string  `json:"name"`
	RatePerHour       float64 `json:"ratePerHour"`
	DiurnalAmplitude  float64 `json:"diurnalAmplitude"`
	PeakHour          float64 `json:"peakHour"`
	DurationMedian    string  `json:"durationMedian"`
	DurationSigma     float64 `json:"durationSigma"`
	GPUWeights        [4]int  `json:"gpuWeights"`
	Priorities        []int32 `json:"priorities"`
	CPUMilliPerGPU    int64   `json:"cpuMilliPerGPU"`
	MemoryBytesPerGPU int64   `json:"memoryBytesPerGPU"`
	median            float64
}

func ParseGenConfig(r io.Reader) (GenConfig, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var cfg GenConfig
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("decode generator config: %w", err)
	}
	if cfg.Jobs < 1 || len(cfg.Teams) == 0 {
		return cfg, fmt.Errorf("generator config needs jobs >= 1 and at least one team")
	}
	for i := range cfg.Teams {
		if err := cfg.Teams[i].validate(); err != nil {
			return cfg, fmt.Errorf("team %q: %w", cfg.Teams[i].Name, err)
		}
	}
	return cfg, nil
}

func (t *TeamGen) validate() error {
	d, err := time.ParseDuration(t.DurationMedian)
	if err != nil {
		return fmt.Errorf("durationMedian: %w", err)
	}
	t.median = d.Seconds()
	total := 0
	for _, w := range t.GPUWeights {
		total += max(w, 0)
	}
	switch {
	case t.Name == "":
		return fmt.Errorf("empty name")
	case t.RatePerHour <= 0 || t.median <= 0 || t.DurationSigma < 0:
		return fmt.Errorf("rate and median duration must be positive")
	case t.DiurnalAmplitude < 0 || t.DiurnalAmplitude > 1:
		return fmt.Errorf("diurnalAmplitude must be within [0, 1]")
	case total == 0 || len(t.Priorities) == 0:
		return fmt.Errorf("needs gpu weights and priorities")
	}
	return nil
}

type teamStream struct {
	team *TeamGen
	rng  *rand.Rand
	next float64
}

func Generate(cfg GenConfig) []Job {
	streams := make([]*teamStream, len(cfg.Teams))
	for i := range cfg.Teams {
		s := &teamStream{team: &cfg.Teams[i], rng: rand.New(rand.NewPCG(cfg.Seed, uint64(i)))}
		s.advance()
		streams[i] = s
	}
	jobs := make([]Job, 0, cfg.Jobs)
	for row := 1; row <= cfg.Jobs; row++ {
		s := streams[0]
		for _, o := range streams[1:] {
			if o.next < s.next {
				s = o
			}
		}
		jobs = append(jobs, s.job(row))
		s.advance()
	}
	return jobs
}

func (s *teamStream) rate(hours float64) float64 {
	t := s.team
	return t.RatePerHour * (1 + t.DiurnalAmplitude*math.Cos(2*math.Pi*(hours-t.PeakHour)/24))
}

func (s *teamStream) advance() {
	peak := s.team.RatePerHour * (1 + s.team.DiurnalAmplitude)
	for {
		s.next += s.rng.ExpFloat64() / peak
		if s.rng.Float64()*peak <= s.rate(s.next) {
			return
		}
	}
}

func (s *teamStream) job(row int) Job {
	t := s.team
	seconds := math.Max(1, math.Round(t.median*math.Exp(t.DurationSigma*s.rng.NormFloat64())))
	gpu := gpuChoices[s.pickWeighted()]
	return Job{
		ID:       engine.WorkloadID(fmt.Sprintf("%s/job-%06d", t.Name, row)),
		Submit:   time.Duration(math.Floor(s.next*3600)) * time.Second,
		Duration: time.Duration(seconds) * time.Second,
		Queue:    t.Name,
		Priority: t.Priorities[s.rng.IntN(len(t.Priorities))],
		Pods:     1,
		PerPod:   engine.Vector{gpu * t.CPUMilliPerGPU, gpu * t.MemoryBytesPerGPU, gpu},
	}
}

func (s *teamStream) pickWeighted() int {
	total := 0
	for _, w := range s.team.GPUWeights {
		total += max(w, 0)
	}
	n := s.rng.IntN(total)
	for i, w := range s.team.GPUWeights {
		n -= max(w, 0)
		if n < 0 {
			return i
		}
	}
	return len(s.team.GPUWeights) - 1
}
