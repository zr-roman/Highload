// webhook-tunnel-proxy exposes only the sink's webhook endpoint to a temporary tunnel.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"time"
)

func localAddress(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("expected a loopback IP and port")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("host must be a loopback IP")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return errors.New("port must be between 1 and 65535")
	}
	return nil
}

func configuration(listen, rawUpstream string) (*url.URL, error) {
	if err := localAddress(listen); err != nil {
		return nil, fmt.Errorf("invalid listen address: %w", err)
	}
	u, err := url.Parse(rawUpstream)
	if err != nil {
		return nil, fmt.Errorf("invalid upstream URL: %w", err)
	}
	if u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") || u.RawPath != "" {
		return nil, errors.New("upstream must be a local HTTP origin without credentials, path, query or fragment")
	}
	if err = localAddress(u.Host); err != nil {
		return nil, fmt.Errorf("invalid upstream address: %w", err)
	}
	return u, nil
}

func handler(upstream *url.URL) http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	proxy.Transport = &http.Transport{ResponseHeaderTimeout: 10 * time.Second}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.EscapedPath() != "/webhook" || r.URL.RawQuery != "" {
			http.NotFound(w, r)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		proxy.ServeHTTP(w, r)
	})
}

func main() {
	listen := flag.String("listen", "127.0.0.1:15601", "local IP and port to listen on")
	rawUpstream := flag.String("upstream", "http://127.0.0.1:15600", "local HTTP origin of the test sink")
	flag.Parse()
	upstream, err := configuration(*listen, *rawUpstream)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: *listen, Handler: handler(upstream), ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
