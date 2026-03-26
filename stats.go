package main

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

type Stats struct {
	hit, bad, unknown, retry, maxRetry int64
	totalChecks, validChecks           int64
	active                             int64
	cpm                                int64
	latencyAvg                         int64 // EWMA in ms
	targetWorkers                      int64
}

func (s *Stats) IncHit()      { atomic.AddInt64(&s.hit, 1); atomic.AddInt64(&s.validChecks, 1) }
func (s *Stats) IncBad()      { atomic.AddInt64(&s.bad, 1); atomic.AddInt64(&s.validChecks, 1) }
func (s *Stats) IncUnknown()  { atomic.AddInt64(&s.unknown, 1); atomic.AddInt64(&s.validChecks, 1) }
func (s *Stats) IncRetry()    { atomic.AddInt64(&s.retry, 1); atomic.AddInt64(&s.totalChecks, 1) }
func (s *Stats) IncMaxRetry() { atomic.AddInt64(&s.maxRetry, 1); atomic.AddInt64(&s.validChecks, 1) }
func (s *Stats) IncTotal()    { atomic.AddInt64(&s.totalChecks, 1) }
func (s *Stats) StartActive() { atomic.AddInt64(&s.active, 1) }
func (s *Stats) EndActive()   { atomic.AddInt64(&s.active, -1) }

// AddLatency updates EWMA with alpha ~0.05 (1/20).
func (s *Stats) AddLatency(ms int64) {
	for {
		old := atomic.LoadInt64(&s.latencyAvg)
		next := old + (ms-old)/20
		if atomic.CompareAndSwapInt64(&s.latencyAvg, old, next) {
			return
		}
	}
}

func (s *Stats) RunCPM(stop <-chan struct{}) {
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()
	prev := atomic.LoadInt64(&s.totalChecks)
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			cur := atomic.LoadInt64(&s.totalChecks)
			atomic.StoreInt64(&s.cpm, (cur-prev)*15)
			prev = cur
		}
	}
}

func bar(pct float64, w int) string {
	f := max(0, min(int(pct/100*float64(w)), w))
	return strings.Repeat("█", f) + strings.Repeat("░", w-f)
}

func fmtN(n int64) string {
	if n >= 1000 {
		return fmt.Sprintf("%.1fK", float64(n)/1000)
	}
	return fmt.Sprintf("%d", n)
}

func (s *Stats) RunDisplay(total int64, start time.Time, stop <-chan struct{}) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			el := time.Since(start)
			h, m, sec := int(el.Hours()), int(el.Minutes())%60, int(el.Seconds())%60
			vc := atomic.LoadInt64(&s.validChecks)
			act := atomic.LoadInt64(&s.active)
			tw := atomic.LoadInt64(&s.targetWorkers)
			hit := atomic.LoadInt64(&s.hit)
			bad := atomic.LoadInt64(&s.bad)
			unk := atomic.LoadInt64(&s.unknown)
			rtr := atomic.LoadInt64(&s.retry)
			mr := atomic.LoadInt64(&s.maxRetry)
			cpm := atomic.LoadInt64(&s.cpm)
			lat := atomic.LoadInt64(&s.latencyAvg)

			var pct float64
			if total > 0 {
				pct = float64(vc) / float64(total) * 100
			}

			fmt.Fprintf(os.Stdout,
				"\r\x1b[2K[%sSTATS%s] Active: %s%d%s | %s %s%.1f%%%s (%s/%s) | HIT: %s%s%s | BAD: %s%s%s | UNK: %s%s%s | RETRY: %s%s%s | MAX: %s%s%s | CPM: %s%d%s | Lat: %s%dms%s | W: %s%d%s | %dh%02dm%02ds",
				Cyan, Reset,
				Cyan, act, Reset,
				bar(pct, 10), Yellow, pct, Reset, fmtN(vc), fmtN(total),
				Green, fmtN(hit), Reset,
				Red, fmtN(bad), Reset,
				Orange, fmtN(unk), Reset,
				Magenta, fmtN(rtr), Reset,
				DarkRed, fmtN(mr), Reset,
				Blue, cpm, Reset,
				Cyan, lat, Reset,
				Cyan, tw, Reset,
				h, m, sec,
			)
			fmt.Fprintf(os.Stdout, "\x1b]0;LinkedIn VM | %d active | %.1f%% | Hits:%d | CPM:%d\x07", act, pct, hit, cpm)
		}
	}
}

func (s *Stats) PrintFinal(start time.Time) {
	el := int(time.Since(start).Seconds())
	fmt.Fprintf(os.Stdout,
		"\n[*] Done! Hits: %d | Bad: %d | Unknown: %d | Retries: %d | MaxRetry: %d | Time: %ds\n",
		atomic.LoadInt64(&s.hit), atomic.LoadInt64(&s.bad), atomic.LoadInt64(&s.unknown),
		atomic.LoadInt64(&s.retry), atomic.LoadInt64(&s.maxRetry), el,
	)
}
