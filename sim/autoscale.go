package sim

import (
	"math"
	"time"

	"kueuelite/engine"
)

const (
	scaleInterval    = time.Minute
	forecastInterval = 15 * time.Minute
	seasonLength     = 24 * time.Hour
	hwAlpha          = 0.5
	hwBeta           = 0.05
	hwGamma          = 0.4
)

type scaler struct {
	cfg          Autoscaler
	pool         engine.ClusterQueue
	base         engine.Vector
	nodes        int
	provisioning int
	surplusSince time.Time
	billed       steps[int]
	forecast     holtWinters
	sampleSum    float64
	samples      int
}

func newScaler(cfg Config) (*scaler, []engine.ClusterQueue) {
	a := *cfg.Autoscaler
	sc := &scaler{cfg: a, nodes: a.MinNodes, forecast: holtWinters{period: int(seasonLength / forecastInterval)}}
	queues := make([]engine.ClusterQueue, len(cfg.ClusterQueues))
	for i, q := range cfg.ClusterQueues {
		if q.Name == a.Queue {
			sc.pool = q
			q.Nominal = sc.capacity()
		} else {
			sc.base = sc.base.Add(q.Nominal)
		}
		queues[i] = q
	}
	sc.billed.set(start, sc.nodes)
	return sc, queues
}

func (sc *scaler) capacity() engine.Vector {
	var v engine.Vector
	for r := range v {
		v[r] = sc.cfg.NodeShape[r] * int64(sc.nodes)
	}
	return v
}

func (sc *scaler) nodesFor(demand engine.Vector) int {
	n := 0
	for r, per := range sc.cfg.NodeShape {
		if per > 0 {
			n = max(n, int((demand[r]+per-1)/per))
		}
	}
	return n
}

func (s *Sim) scaleTick() error {
	sc := s.scaler
	now := s.clk.now
	usage := s.util.total()
	sc.sample(usage.Add(s.pendingDemand(now)))
	need := sc.nodesFor(usage.Add(s.pendingDemand(now.Add(-sc.cfg.ScaleUpDelay))))
	if sc.cfg.Predictive {
		need = max(need, sc.forecastNodes())
	}
	need = min(max(need, sc.cfg.MinNodes), sc.cfg.MaxNodes)
	if add := need - sc.nodes - sc.provisioning; add > 0 {
		sc.provisioning += add
		sc.billed.set(now, sc.nodes+sc.provisioning)
		s.clk.schedule(now.Add(sc.cfg.ProvisionDelay), nodeAdded, add, 0)
	}
	if err := s.scaleDown(need); err != nil {
		return err
	}
	stuck := len(s.clk.events) == 0 && s.running == 0 && sc.nodes+sc.provisioning >= sc.cfg.MaxNodes
	if s.remaining > 0 && !stuck {
		s.clk.schedule(now.Add(scaleInterval), scaleTick, 0, 0)
	}
	return nil
}

func (s *Sim) scaleDown(need int) error {
	sc := s.scaler
	now := s.clk.now
	excess := sc.nodes - need
	if excess <= 0 || sc.provisioning > 0 {
		sc.surplusSince = time.Time{}
		return nil
	}
	if sc.surplusSince.IsZero() {
		sc.surplusSince = now
	}
	if now.Sub(sc.surplusSince) < sc.cfg.ScaleDownDelay {
		return nil
	}
	sc.surplusSince = time.Time{}
	return s.resize(sc.nodes - excess)
}

func (s *Sim) nodesAdded(count int) error {
	s.scaler.provisioning -= count
	return s.resize(s.scaler.nodes + count)
}

func (s *Sim) resize(nodes int) error {
	sc := s.scaler
	sc.nodes = nodes
	sc.billed.set(s.clk.now, sc.nodes+sc.provisioning)
	sc.pool.Nominal = sc.capacity()
	s.util.capacity.set(s.clk.now, sc.base.Add(sc.pool.Nominal))
	return s.eng.UpsertQueue(sc.pool)
}

func (sc *scaler) sample(demand engine.Vector) {
	sc.sampleSum += float64(demand[engine.GPU])
	sc.samples++
	if sc.samples < int(forecastInterval/scaleInterval) {
		return
	}
	sc.forecast.observe(sc.sampleSum / float64(sc.samples))
	sc.sampleSum, sc.samples = 0, 0
}

func (sc *scaler) forecastNodes() int {
	if sc.forecast.n < sc.forecast.period {
		return 0
	}
	ahead := max(1, int(math.Ceil(float64(sc.cfg.ProvisionDelay)/float64(forecastInterval))))
	gpus := math.Max(0, sc.forecast.predict(ahead))
	return int(math.Ceil(gpus / float64(sc.cfg.NodeShape[engine.GPU])))
}

func (s *Sim) pendingDemand(since time.Time) engine.Vector {
	var v engine.Vector
	for i := range s.pending {
		if !s.jobs[i].pendingSince.After(since) {
			v = v.Add(s.jobs[i].request)
		}
	}
	return v
}

type holtWinters struct {
	period int
	n      int
	level  float64
	trend  float64
	season []float64
}

func (h *holtWinters) observe(x float64) {
	if h.n < h.period {
		h.season = append(h.season, x)
		h.n++
		if h.n == h.period {
			h.initialize()
		}
		return
	}
	i := h.n % h.period
	prev := h.level
	h.level = hwAlpha*(x-h.season[i]) + (1-hwAlpha)*(h.level+h.trend)
	h.trend = hwBeta*(h.level-prev) + (1-hwBeta)*h.trend
	h.season[i] = hwGamma*(x-h.level) + (1-hwGamma)*h.season[i]
	h.n++
}

func (h *holtWinters) initialize() {
	sum := 0.0
	for _, x := range h.season {
		sum += x
	}
	h.level = sum / float64(h.period)
	for i := range h.season {
		h.season[i] -= h.level
	}
}

func (h *holtWinters) predict(ahead int) float64 {
	return h.level + float64(ahead)*h.trend + h.season[(h.n-1+ahead)%h.period]
}

type step[T comparable] struct {
	at    time.Time
	value T
}

type steps[T comparable] []step[T]

func (s *steps[T]) set(at time.Time, v T) {
	n := len(*s)
	if n > 0 && (*s)[n-1].value == v {
		return
	}
	if n > 0 && (*s)[n-1].at.Equal(at) {
		(*s)[n-1].value = v
		return
	}
	*s = append(*s, step[T]{at: at, value: v})
}

func (s steps[T]) integrate(end time.Time, f func(T) float64) float64 {
	total := 0.0
	for i, st := range s {
		until := end
		if i+1 < len(s) && s[i+1].at.Before(end) {
			until = s[i+1].at
		}
		if until.After(st.at) {
			total += f(st.value) * until.Sub(st.at).Seconds()
		}
	}
	return total
}
