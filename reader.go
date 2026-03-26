package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
)

// CountLines quickly counts non-empty lines.
func CountLines(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	var n int64
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n, sc.Err()
}

// ReadCombos streams lines into ch; closes ch when done.
func ReadCombos(ctx context.Context, path string, ch chan<- string) {
	defer close(ch)

	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[!] Cannot open %s: %v\n", path, err)
		return
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		select {
		case ch <- line:
		case <-ctx.Done():
			return
		}
	}
}
