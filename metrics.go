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
}

type series struct {
	samples          []sample
	requests, errors int
}

type flowStats struct {
	Started, Completed, Failed int
	slow, affected             map[int]bool
}

// Recorder aggregates in memory: fine for thousands of users, not millions.
type Recorder struct {
	mu       sync.Mutex
	begin    time.Time
	series   map[string]*series
	flows    map[string]*flowStats
	failures []string
	dropped  int
}

func NewRecorder() *Recorder {
	return &Recorder{begin: time.Now(), series: map[string]*series{}, flows: map[string]*flowStats{}}
}

func (r *Recorder) flow(name string) *flowStats {
	if r.flows[name] == nil {
		r.flows[name] = &flowStats{slow: map[int]bool{}, affected: map[int]bool{}}
	}
	return r.flows[name]
}

func (r *Recorder) Started(f string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flow(f).Started++
}

func (r *Recorder) Finished(f string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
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
	f := r.flow(x.Owner)
	for _, key := range []string{"flow: " + x.Flow, "endpoint: " + x.Flow + " / " + x.Step} {
		s := r.series[key]
		if s == nil {
			s = &series{}
			r.series[key] = s
		}
		s.requests++
		if x.Err != "" {
			s.errors++
		}
		if !x.Dropped {
			s.samples = append(s.samples, sample{int(x.Done.Sub(r.begin).Seconds()),
				ms(x.Done.Sub(x.Intended)), ms(x.Start.Sub(x.Intended)), ms(x.Done.Sub(x.Start))})
		}
	}
	if x.Dropped {
		r.dropped++
	}
	if slowMS > 0 && ms(x.Done.Sub(x.Intended)) > slowMS {
		f.slow[x.User], f.affected[x.User] = true, true
	}
	if x.Err != "" {
		f.affected[x.User] = true
		if len(r.failures) < 50 {
			r.failures = append(r.failures, x.Owner+" / "+x.Step+" (user "+itoa(x.User)+"): "+x.Err)
		}
	}
}

type Stats struct {
	Mean, P50, P95, P99 float64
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
	return Stats{sum / float64(len(v)), at(50), at(95), at(99)}
}

type Point struct {
	Sec int
	Stats
}

type Chart struct {
	Name             string
	Requests, Errors int
	Total            Stats
	QueueP95         float64
	ServerP95        float64
	Points           []Point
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
	Failures []string
}

func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := Snapshot{Dropped: r.dropped, Degraded: r.dropped > 0, Failures: slices.Clone(r.failures)}
	for name, f := range r.flows {
		out.Flows = append(out.Flows, FlowRow{name, *f, len(f.slow), len(f.affected)})
	}
	for name, s := range r.series {
		var total, queue, server []float64
		bySec := map[int][]float64{}
		for _, x := range s.samples {
			total, queue, server = append(total, x.total), append(queue, x.queue), append(server, x.server)
			bySec[x.sec] = append(bySec[x.sec], x.total)
		}
		c := Chart{Name: name, Requests: s.requests, Errors: s.errors, Total: stats(total),
			QueueP95: stats(queue).P95, ServerP95: stats(server).P95}
		for sec, v := range bySec {
			c.Points = append(c.Points, Point{sec, stats(v)})
		}
		slices.SortFunc(c.Points, func(a, b Point) int { return a.Sec - b.Sec })
		out.Degraded = out.Degraded || c.QueueP95 > 100
		out.Charts = append(out.Charts, c)
	}
	slices.SortFunc(out.Charts, func(a, b Chart) int { return compare(a.Name, b.Name) })
	slices.SortFunc(out.Flows, func(a, b FlowRow) int { return compare(a.Name, b.Name) })
	return out
}
