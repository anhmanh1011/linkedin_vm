package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

func main() {
	// find base dir: prefer exe dir if emails.txt exists there, else cwd
	base := "."
	if exe, err := os.Executable(); err == nil {
		d := filepath.Dir(exe)
		if _, err := os.Stat(filepath.Join(d, "emails.txt")); err == nil {
			base = d
		}
	}
	if base == "." {
		if wd, err := os.Getwd(); err == nil {
			base = wd
		}
	}

	comboPath := filepath.Join(base, "emails.txt")
	proxyPath := filepath.Join(base, "proxy.txt")

	total, err := CountLines(comboPath)
	if err != nil || total == 0 {
		fmt.Fprintf(os.Stderr, "[!] No combos in %s\n", comboPath)
		os.Exit(1)
	}

	pool := LoadProxies(proxyPath)

	dir, err := InitResultsDir(base)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[!] Cannot create results dir: %v\n", err)
		os.Exit(1)
	}

	// clear screen
	fmt.Print("\x1b[2J\x1b[H")
	fmt.Fprintf(os.Stderr, "[*] Combos: %d | Proxies: %d | Workers: %d\n", total, len(pool.list), InitialWorkers)
	fmt.Fprintf(os.Stderr, "[*] Results: %s\n", dir)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	comboCh := make(chan string, ComboChanSize)
	resultCh := make(chan Result, ResultChanSize)
	logCh := make(chan Result, ResultChanSize) // retry debug logs

	st := &Stats{}
	st.targetWorkers = int64(InitialWorkers)
	startTime := time.Now()

	stopCPM := make(chan struct{})
	stopDisplay := make(chan struct{})
	writerDone := make(chan struct{})

	go st.RunCPM(stopCPM)
	go st.RunDisplay(total, startTime, stopDisplay)

	w, err := NewWriter(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[!] Writer init failed: %v\n", err)
		os.Exit(1)
	}
	logDone := make(chan struct{})
	go w.Run(resultCh, writerDone)
	go w.RunLog(logCh, logDone)
	go ReadCombos(ctx, comboPath, comboCh)

	var wg sync.WaitGroup
	tuner := NewTuner(st, pool, comboCh, resultCh, logCh, &wg)

	n := InitialWorkers
	if int64(n) > total {
		n = int(total)
	}
	tuner.Spawn(ctx, n)
	go tuner.Run(ctx)

	wg.Wait()
	close(resultCh)
	close(logCh)
	<-writerDone
	<-logDone

	close(stopCPM)
	close(stopDisplay)

	st.PrintFinal(startTime)
}
