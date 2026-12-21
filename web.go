package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"path"
	"time"
)

//go:embed web benchmarks/jobs-arm64.json benchmarks/suite-arm64.json benchmarks/engines-arm64.json benchmarks/external-arm64.json benchmarks/failover-arm64.json
var workbenchFiles embed.FS

func runWeb(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("web", flag.ContinueOnError)
	address := flags.String("listen", "127.0.0.1:8070", "loopback address for the workbench")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	host, _, err := net.SplitHostPort(*address)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() || flags.NArg() != 0 {
		return errors.New("provide a numeric loopback address and port")
	}
	static, err := fs.Sub(workbenchFiles, "web")
	if err != nil {
		return err
	}
	benchmarks, err := fs.Sub(workbenchFiles, "benchmarks")
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/data/", http.StripPrefix("/data/", http.FileServer(http.FS(benchmarks))))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && path.Base(r.URL.Path) == "index.html" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/" && path.Ext(r.URL.Path) == "" {
			http.NotFound(w, r)
			return
		}
		http.FileServer(http.FS(static)).ServeHTTP(w, r)
	})
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 4 * time.Second}
	fmt.Printf("Queue Recovery workbench at http://%s\n", listener.Addr())
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = server.Shutdown(stop)
		case <-done:
		}
	}()
	err = server.Serve(listener)
	close(done)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
