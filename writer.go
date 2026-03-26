package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type Writer struct {
	vf, mf, lf *os.File
	vw, mw, lw *bufio.Writer
	seen       map[string]struct{}
}

func InitResultsDir(base string) (string, error) {
	dir := filepath.Join(base, "Results", time.Now().Format("2006-01-02_15-04-05"))
	return dir, os.MkdirAll(dir, 0755)
}

func NewWriter(dir string) (*Writer, error) {
	vf, err := os.OpenFile(filepath.Join(dir, "Linkedin_Valid.txt"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	mf, err := os.OpenFile(filepath.Join(dir, "Max_Retries.txt"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		vf.Close()
		return nil, err
	}
	lf, err := os.OpenFile(filepath.Join(dir, "Debug_Log.txt"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		vf.Close()
		mf.Close()
		return nil, err
	}
	return &Writer{
		vf:   vf,
		mf:   mf,
		lf:   lf,
		vw:   bufio.NewWriterSize(vf, WriterBufSize),
		mw:   bufio.NewWriterSize(mf, WriterBufSize),
		lw:   bufio.NewWriterSize(lf, WriterBufSize),
		seen: make(map[string]struct{}),
	}, nil
}

// Run consumes results from ch until it closes. Flushes every 2s.
func (w *Writer) Run(ch <-chan Result, done chan<- struct{}) {
	defer func() {
		w.vw.Flush()
		w.mw.Flush()
		w.lw.Flush()
		w.vf.Close()
		w.mf.Close()
		w.lf.Close()
		close(done)
	}()

	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()

	for {
		select {
		case r, ok := <-ch:
			if !ok {
				return
			}
			w.write(r)
		case <-tick.C:
			w.vw.Flush()
			w.mw.Flush()
			w.lw.Flush()
		}
	}
}

// RunLog consumes retry debug logs and writes to Debug_Log.txt.
func (w *Writer) RunLog(ch <-chan Result, done chan<- struct{}) {
	defer close(done)
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		select {
		case r, ok := <-ch:
			if !ok {
				w.lw.Flush()
				return
			}
			if r.Log != "" {
				ts := time.Now().Format("15:04:05")
				fmt.Fprintf(w.lw, "[%s] %s | %s\n", ts, r.Email, r.Log)
			}
		case <-tick.C:
			w.lw.Flush()
		}
	}
}

func (w *Writer) write(r Result) {
	line := fmt.Sprintf("%s:%s\n", r.Email, r.Password)
	switch r.Type {
	case Hit:
		key := r.Email + ":" + r.Password
		if _, dup := w.seen[key]; !dup {
			w.seen[key] = struct{}{}
			w.vw.WriteString(line)
		}
	case MaxRetryResult, Unknown:
		w.mw.WriteString(line)
	}
	// final result log (HIT/BAD/MAX_RETRY) also goes to debug log
	if r.Log != "" {
		ts := time.Now().Format("15:04:05")
		fmt.Fprintf(w.lw, "[%s] %s | %s\n", ts, r.Email, r.Log)
	}
}
