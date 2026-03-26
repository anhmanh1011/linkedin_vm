package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Tuner struct {
	st      *Stats
	pool    *ProxyPool
	combo   <-chan string
	results chan<- Result
	logCh   chan<- Result // for retry debug logs
	wg      *sync.WaitGroup
	alive   int64
}

func NewTuner(st *Stats, pool *ProxyPool, combo <-chan string, results chan<- Result, logCh chan<- Result, wg *sync.WaitGroup) *Tuner {
	return &Tuner{st: st, pool: pool, combo: combo, results: results, logCh: logCh, wg: wg}
}

func (t *Tuner) Spawn(ctx context.Context, n int) {
	for range n {
		t.spawnOne(ctx)
	}
}

func (t *Tuner) spawnOne(ctx context.Context) {
	t.wg.Add(1)
	atomic.AddInt64(&t.alive, 1)
	go func() {
		defer t.wg.Done()
		defer atomic.AddInt64(&t.alive, -1)
		for {
			// self-termination: atomically claim an exit slot
			if atomic.LoadInt64(&t.alive) > atomic.LoadInt64(&t.st.targetWorkers) {
				return
			}

			select {
			case <-ctx.Done():
				return
			case line, ok := <-t.combo:
				if !ok {
					return
				}
				r := check(ctx, line, t.pool, t.st, t.logCh)
				select {
				case t.results <- r:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
}

func (t *Tuner) Run(ctx context.Context) {
	select {
	case <-time.After(TunerWarmup):
	case <-ctx.Done():
		return
	}

	tick := time.NewTicker(TunerInterval)
	defer tick.Stop()

	prevChecks := atomic.LoadInt64(&t.st.totalChecks)
	prevRetries := atomic.LoadInt64(&t.st.retry)
	var prevThru int64

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			curC := atomic.LoadInt64(&t.st.totalChecks)
			curR := atomic.LoadInt64(&t.st.retry)
			thru := curC - prevChecks
			retryD := curR - prevRetries
			prevChecks = curC
			prevRetries = curR

			target := atomic.LoadInt64(&t.st.targetWorkers)

			var errRate float64
			if thru+retryD > 0 {
				errRate = float64(retryD) / float64(thru+retryD)
			}

			var next int64
			switch {
			case thru > 0 && errRate < 0.3:
				next = min(target+target/10, MaxWorkers)
			case thru < prevThru || errRate > 0.5:
				next = max(target-target/5, MinWorkers)
			default:
				next = target
			}
			prevThru = thru

			if next != target {
				atomic.StoreInt64(&t.st.targetWorkers, next)
				fmt.Fprintf(os.Stderr, "[TUNER] %d → %d (thru=%d err=%.0f%%)\n", target, next, thru, errRate*100)
				if next > target {
					for range next - target {
						t.spawnOne(ctx)
					}
				}
			}
		}
	}
}
