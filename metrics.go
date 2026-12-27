package main

import (
	"slices"
	"sync"
	"time"
)

type Result struct {
	Flow, Owner, Step     string
	User, Status          int
	Intended, Start, Done time.Time
	Dropped               bool
	Err                   string
}

type sample struct {
	sec                  int
	total, queue, server float64
	failed, dropped      bool
}

type series struct {
	samples                []sample
	requests, errors       int
	users, slow, affected  map[int]bool
	threshold              float64
}

type flowStats struct {
	Started, Completed, Failed int
	slow, affected             map[int]bool
}

type Example struct {
	User, Sec int
	Error     string
}

type FailureGroup struct {
	Flow, Step    string
	Status, Count int
	Examples      []Example // first 10
}

// Recorder aggregates in memory: fine for thousands of users, not millions.
type Recorder struct {
	mu       sync.Mutex
	begin    time.Time
	series   map[string]*series
	flows    map[string]*flowStats
	failures map[string]*FailureGroup
	dropped  int
	health   Health
	remote   bool
	pending  []Event
	lost     bool
	baseline map[string]Base
}

func NewRecorder() *Recorder {
	return &Recorder{begin: time.Now(), series: map[string]*series{},
		flows: map[string]*flowStats{}, failures: map[string]*FailureGroup{}}
}

func (r *Recorder) flow(name string) *flowStats {
	if r.flows[name] == nil {
		r.flows[name] = &flowStats{slow: map[int]bool{}, affected: map[int]bool{}}
	}
	return r.flows[name]
}

// forward queues the event for the coordinator when running as a worker.
func (r *Recorder) forward(e Event) bool {
	if r.remote {
		r.pending = append(r.pending, e)
	}
	return r.remote
}

func (r *Recorder) Started(f string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.forward(Event{Kind: "start", Flow: f}) {
		r.flow(f).Started++
	}
}

func (r *Recorder) Finished(f string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.forward(Event{Kind: "finish", Flow: f, OK: ok}) {
		return
	}
	if ok {
		r.flow(f).Completed++
	} else {
		r.flow(f).Failed++
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (r *Recorder) Add(x Result, slowMS float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.forward(Event{Kind: "result", Result: x, SlowMS: slowMS}) {
		return
	}
	endpoint := "endpoint: " + x.Flow + " / " + x.Step
	if slowMS == 0 {
		slowMS = r.baseline[endpoint].P95
	}
	slow := slowMS > 0 && ms(x.Done.Sub(x.Intended)) > slowMS
	failed := x.Err != ""
	sec := max(0, int(x.Done.Sub(r.begin).Seconds()))
	for _, key := range []string{"flow: " + x.Flow, endpoint} {
		s := r.series[key]
		if s == nil {
			s = &series{users: map[int]bool{}, slow: map[int]bool{}, affected: map[int]bool{}}
			r.series[key] = s
		}
		if key == endpoint {
			s.threshold = slowMS
		}
		s.requests++
		s.users[x.User] = true
		if failed {
			s.errors++
		}
		if slow {
			s.slow[x.User] = true
		}
		if slow || failed {
			s.affected[x.User] = true
		}
		s.samples = append(s.samples, sample{sec, ms(x.Done.Sub(x.Intended)),
			ms(x.Start.Sub(x.Intended)), ms(x.Done.Sub(x.Start)), failed, x.Dropped})
	}
	f := r.flow(x.Owner)
	if slow {
		f.slow[x.User] = true
	}
	if slow || failed {
		f.affected[x.User] = true
	}
	if x.Dropped {
		r.dropped++
	}
	if failed {
		key := x.Flow + "/" + x.Step + "/" + itoa(x.Status)
		g := r.failures[key]
		if g == nil {
			g = &FailureGroup{Flow: x.Flow, Step: x.Step, Status: x.Status}
			r.failures[key] = g
		}
		g.Count++
		if len(g.Examples) < 10 {
			g.Examples = append(g.Examples, Example{x.User, sec, x.Err})
		}
	}
}

type Stats struct {
	Mean, P50, P95, P99, Max float64
}

func stats(v []float64) Stats {
	if len(v) == 0 {
		return Stats{}
	}
	slices.Sort(v)
	sum := 0.0
	for _, x := range v {
		sum += x
	}
	at := func(p int) float64 { return v[(len(v)*p+99)/100-1] } // nearest rank
	return Stats{sum / float64(len(v)), at(50), at(95), at(99), v[len(v)-1]}
}

type Point struct {
	Sec, Throughput int
	ErrorRate       float64
	Stats
}

type Chart struct {
	Name                               string
	Requests, Errors                   int
	Users, Slow, Affected              int
	Threshold, Throughput, ErrorRate   float64
	Total                              Stats
	QueueP95, ServerP95                float64
	Baseline                           *Base
	Points                             []Point
}

type FlowRow struct {
	Name string
	flowStats
	Slow, Affected int
}

type Snapshot struct {
	Degraded bool
	Dropped  int
	Flows    []FlowRow
	Charts   []Chart
	Failures []FailureGroup
	Health   Health
}

func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := Snapshot{Dropped: r.dropped, Health: r.health,
		Degraded: r.dropped > 0 || r.lost || r.health.MaxLagMS > 100}
	for name, f := range r.flows {
		out.Flows = append(out.Flows, FlowRow{name, *f, len(f.slow), len(f.affected)})
	}
	for _, g := range r.failures {
		c := *g
		c.Examples = slices.Clone(g.Examples)
		out.Failures = append(out.Failures, c)
	}
	for name, s := range r.series {
		var total, queue, server []float64
		bySec := map[int][]sample{}
		first, last := -1, 0
		for _, x := range s.samples {
			bySec[x.sec] = append(bySec[x.sec], x)
			if first < 0 || x.sec < first {
				first = x.sec
			}
			last = max(last, x.sec)
			if !x.dropped {
				total, queue, server = append(total, x.total), append(queue, x.queue), append(server, x.server)
			}
		}
		c := Chart{Name: name, Requests: s.requests, Errors: s.errors,
			Users: len(s.users), Slow: len(s.slow), Affected: len(s.affected), Threshold: s.threshold,
			Throughput: float64(len(total)) / float64(last-first+1),
			ErrorRate:  100 * float64(s.errors) / float64(s.requests),
			Total:      stats(total), QueueP95: stats(queue).P95, ServerP95: stats(server).P95}
		if b, ok := r.baseline[name]; ok {
			c.Baseline = &b
		}
		for sec := first; sec <= last; sec++ { // idle seconds show as zero
			var v []float64
			errs := 0
			for _, x := range bySec[sec] {
				if !x.dropped {
					v = append(v, x.total)
				}
				if x.failed {
					errs++
				}
			}
			p := Point{Sec: sec, Throughput: len(v), Stats: stats(v)}
			if n := len(bySec[sec]); n > 0 {
				p.ErrorRate = 100 * float64(errs) / float64(n)
			}
			c.Points = append(c.Points, p)
		}
		out.Degraded = out.Degraded || c.QueueP95 > 100
		out.Charts = append(out.Charts, c)
	}
	slices.SortFunc(out.Charts, func(a, b Chart) int { return compare(a.Name, b.Name) })
	slices.SortFunc(out.Flows, func(a, b FlowRow) int { return compare(a.Name, b.Name) })
	slices.SortFunc(out.Failures, func(a, b FailureGroup) int { return b.Count - a.Count })
	return out
}
