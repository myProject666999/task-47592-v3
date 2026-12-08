// Command ingestd is the sample-ingestion server: it accepts TCP connections
// carrying line-delimited JSON records, validates each record, writes valid
// records to the downstream (stdout or -out file) and reports dropped
// records with line number and stream offset to stderr.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"ingestd/ingest"
)

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	out := flag.String("out", "", "downstream file (default stdout)")
	maxLine := flag.Int("maxline", ingest.DefaultMaxLineBytes, "max record size in bytes")
	grace := flag.Duration("grace", 1800*time.Millisecond, "shutdown grace period")
	flag.Parse()

	var w *bufio.Writer
	if *out == "" {
		w = bufio.NewWriterSize(os.Stdout, 256*1024)
	} else {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatalf("open downstream: %v", err)
		}
		defer f.Close()
		w = bufio.NewWriterSize(f, 256*1024)
	}

	// Downstream: one shared writer, serialized. A slow downstream blocks
	// the connection goroutine that is writing, which pushes back on that
	// connection's reader via TCP flow control.
	var mu sync.Mutex
	sink := ingest.SinkFunc(func(rec []byte) {
		mu.Lock()
		w.Write(rec)
		w.WriteByte('\n')
		mu.Unlock()
	})
	drops := ingest.DropFunc(func(d ingest.Drop) {
		fmt.Fprintf(os.Stderr, "drop line=%d offset=%d reason=%s\n", d.LineNo, d.Offset, d.Reason)
	})

	srv := ingest.NewServer(ingest.Config{MaxLineBytes: *maxLine}, sink, drops)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("ingestd listening on %s", ln.Addr())

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ln) }()

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	select {
	case s := <-sig:
		log.Printf("received %s, shutting down", s)
	case err := <-serveDone:
		log.Printf("serve ended: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *grace)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	mu.Lock()
	w.Flush()
	mu.Unlock()
}
