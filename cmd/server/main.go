package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"mini-redis/internal/aof"
	"mini-redis/internal/metrics"
	"mini-redis/internal/resp"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
	"mini-redis/internal/web"
)

func main() {
	defaultHTTP := ":8080"
	if envPort := strings.TrimSpace(os.Getenv("PORT")); envPort != "" {
		defaultHTTP = ":" + strings.TrimPrefix(envPort, ":")
	}

	addr := flag.String("addr", ":6379", "TCP address to listen on")
	httpAddr := flag.String("http", defaultHTTP, "HTTP dashboard address (empty disables dashboard)")
	maxKeys := flag.Int("max-keys", 0, "Maximum keys before LRU eviction (0 = unlimited)")
	sweepInterval := flag.Duration("sweep-interval", 1*time.Second, "Background TTL sweep interval")
	aofPath := flag.String("aof", "appendonly.aof", "Path to AOF persistence file (empty disables AOF)")
	aofSync := flag.String("aof-sync", "everysec", "AOF disk sync policy: always, everysec, or no")
	flag.Parse()

	syncPolicy, err := aof.ParseSyncPolicy(*aofSync)
	if err != nil {
		log.Fatal(err)
	}

	st := store.New(store.Config{
		MaxKeys:       *maxKeys,
		SweepInterval: *sweepInterval,
	})
	defer st.Close()

	collector := metrics.NewCollector()
	defer collector.Close()

	router := server.NewRouter(st)

	var aofLog *aof.Logger
	if *aofPath != "" {
		aofLog, err = aof.Open(*aofPath, syncPolicy)
		if err != nil {
			log.Fatalf("failed to open AOF file %s: %v", *aofPath, err)
		}
		defer func() {
			if err := aofLog.Close(); err != nil {
				log.Printf("AOF close error: %v", err)
			}
		}()

		replayed, err := aofLog.Load(func(args []string) error {
			res := router.Execute(args)
			if res.Reply.Kind == resp.KindError {
				return fmt.Errorf("command %v failed: %s", args, res.Reply.Str)
			}
			return nil
		})
		if err != nil {
			log.Fatalf("failed to replay AOF %s: %v", *aofPath, err)
		}
		log.Printf("Recovered %d commands from AOF (%s, sync=%s)", replayed, *aofPath, *aofSync)

		// Attach WriteHook only after replay so recovered commands are not re-appended.
		router.SetWriteHook(func(args []string) {
			if err := aofLog.Append(args); err != nil {
				log.Printf("AOF append error: %v", err)
			}
		})
	}

	// Attach CommandHook after AOF replay so startup recovery does not skew runtime ops/sec metrics.
	router.SetCommandHook(collector.RecordCommand)

	tcpSrv := server.NewTCPServer(*addr, router)
	if err := tcpSrv.Listen(); err != nil {
		log.Fatalf("failed to bind TCP server on %s: %v", *addr, err)
	}
	log.Printf("Mini-Redis TCP server listening on %s (max-keys=%d)", tcpSrv.Addr(), *maxKeys)

	errCh := make(chan error, 2)
	go func() {
		errCh <- tcpSrv.Serve()
	}()

	var webSrv *web.Server
	if *httpAddr != "" {
		webSrv, err = web.NewServer(web.Config{
			Addr:    *httpAddr,
			TCPAddr: displayAddr(tcpSrv.Addr()),
			Store:   st,
			Router:  router,
			Metrics: collector,
			AOF:     aofLog,
			AOFPath: *aofPath,
		})
		if err != nil {
			log.Fatalf("failed to initialize dashboard server: %v", err)
		}
		if err := webSrv.Listen(); err != nil {
			log.Fatalf("failed to bind HTTP dashboard on %s: %v", *httpAddr, err)
		}
		log.Printf("Mini-Redis Live Dashboard available at http://%s", displayAddr(webSrv.Addr()))
		go func() {
			errCh <- webSrv.Serve()
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("received %s, shutting down...", sig)
		if webSrv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := webSrv.Shutdown(ctx); err != nil {
				log.Printf("dashboard shutdown error: %v", err)
			}
			cancel()
		}
		if err := tcpSrv.Close(); err != nil {
			log.Printf("server close error: %v", err)
		}
	case err := <-errCh:
		if err != nil {
			log.Fatalf("server error: %v", err)
		}
	}
}

func displayAddr(listenAddr string) string {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return listenAddr
	}
	if host == "" || host == "::" || host == "0.0.0.0" {
		return net.JoinHostPort("localhost", port)
	}
	return listenAddr
}
