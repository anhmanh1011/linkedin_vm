package main

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"strings"
	"time"
)

type ProxyPool struct {
	list      []string
	proxyType string
	active    bool
}

func LoadProxies(path string) *ProxyPool {
	p := &ProxyPool{proxyType: "http"}
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[*] No proxy file, running direct.\n")
		return p
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			p.list = append(p.list, line)
		}
	}
	if len(p.list) == 0 {
		fmt.Fprintf(os.Stderr, "[*] Proxy file empty.\n")
		return p
	}
	p.active = true
	p.detect()
	fmt.Fprintf(os.Stderr, "[+] Proxies: %d (%s)\n", len(p.list), p.proxyType)
	return p
}

func (p *ProxyPool) detect() {
	s := strings.ToLower(p.list[0])
	switch {
	case strings.HasPrefix(s, "socks5://"):
		p.proxyType = "socks5"
	case strings.HasPrefix(s, "socks4://"):
		p.proxyType = "socks4"
	case strings.HasPrefix(s, "http://"), strings.HasPrefix(s, "https://"):
		p.proxyType = "http"
	}
}

func (p *ProxyPool) randomURL() *url.URL {
	if !p.active || len(p.list) == 0 {
		return nil
	}
	raw := p.list[rand.Intn(len(p.list))]
	proxy := strings.TrimSpace(raw)
	pt := p.proxyType

	for _, scheme := range []string{"socks5://", "socks4://", "https://", "http://"} {
		if strings.HasPrefix(strings.ToLower(proxy), scheme) {
			pt = strings.TrimRight(scheme, ":/")
			proxy = proxy[len(scheme):]
			break
		}
	}
	u, err := url.Parse(fmt.Sprintf("%s://%s", pt, proxy))
	if err != nil {
		return nil
	}
	return u
}

// NewClient returns an http.Client tuned for one check cycle.
// Each call gets a fresh transport + cookie jar (rotating proxy per request).
func (p *ProxyPool) NewClient() *http.Client {
	jar, _ := cookiejar.New(nil)

	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: -1, // disable keep-alive since we rotate proxies
	}

	tr := &http.Transport{
		DialContext:         dialer.DialContext,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
		TLSHandshakeTimeout: 5 * time.Second,
		DisableKeepAlives:   true,
		MaxIdleConns:        0,
		ForceAttemptHTTP2:   false,
	}

	if u := p.randomURL(); u != nil {
		tr.Proxy = http.ProxyURL(u)
	}

	return &http.Client{
		Timeout:   RequestTimeout,
		Jar:       jar,
		Transport: tr,
	}
}
