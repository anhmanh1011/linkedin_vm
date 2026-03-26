package main

import "time"

const (
	InitialURL = "https://www.linkedin.com/learning-login?appToken=QBEwGmQEm3%2BQT2sriXhSNoGfcviCFn55PeOhmd8tUHw%3D&authUUID=TKqcxoZrRfyKUW1hsDnRFw%3D%3D&redirect=lilearning%3A%2F%2Fwww.linkedin.com%2Flearning%2Fllfe-callback&source=learning-ios_2024.0229.1519"
	LoginURL   = "https://www.linkedin.com/learning-login/"

	RequestTimeout   = 5 * time.Second
	MaxRetries       = 15
	RetryBackoffBase = 0.5
	RetryBackoffMax  = 10.0

	ComboChanSize  = 5000
	ResultChanSize = 1000
	InitialWorkers = 200
	MinWorkers     = 50
	MaxWorkers     = 2000
	TunerInterval  = 5 * time.Second
	TunerWarmup    = 10 * time.Second

	WriterBufSize = 64 * 1024
)

const (
	Reset   = "\x1b[0m"
	Cyan    = "\x1b[96m"
	Yellow  = "\x1b[93m"
	Green   = "\x1b[92m"
	Red     = "\x1b[91m"
	Orange  = "\x1b[33m"
	Magenta = "\x1b[95m"
	DarkRed = "\x1b[31m"
	Blue    = "\x1b[94m"
)

var defaultHeaders = [2]string{
	"User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.6312.58 Safari/537.36",
}

// headers that never change — set once on each request
var staticHeaders = [][2]string{
	{"Sec-Ch-Ua", `"Chromium";v="123", "Not:A-Brand";v="8"`},
	{"Sec-Ch-Ua-Mobile", "?0"},
	{"Sec-Ch-Ua-Platform", `"Windows"`},
	{"Upgrade-Insecure-Requests", "1"},
	{"Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8"},
	// Accept-Encoding omitted — Go's http.Transport handles gzip automatically
	// when we don't set it manually. Setting it manually disables auto-decompression.
	{"Accept-Language", "en-US,en;q=0.9"},
	{"Priority", "u=0, i"},
	{"Sec-Fetch-Mode", "navigate"},
	{"Sec-Fetch-User", "?1"},
	{"Sec-Fetch-Dest", "document"},
}
