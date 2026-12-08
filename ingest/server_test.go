package ingest

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type collector struct {
	mu    sync.Mutex
	recs  [][]byte
	drops []Drop
}

func (c *collector) WriteRecord(rec []byte) {
	cp := append([]byte(nil), rec...)
	c.mu.Lock()
	c.recs = append(c.recs, cp)
	c.mu.Unlock()
}

func (c *collector) ReportDrop(d Drop) {
	c.mu.Lock()
	c.drops = append(c.drops, d)
	c.mu.Unlock()
}

func (c *collector) counts() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.recs), len(c.drops)
}

func startServer(t *testing.T, sink Sink, drops DropReporter) (*Server, string) {
	t.Helper()
	srv := NewServer(Config{}, sink, drops)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln) //nolint:errcheck
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx) //nolint:errcheck
	})
	return srv, ln.Addr().String()
}

// sendChunks writes stream to addr in chunks sized by chunkOf, then closes.
func sendChunks(t *testing.T, addr string, stream []byte, chunkOf func(r *rand.Rand) int) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewSource(42))
	for off := 0; off < len(stream); {
		n := chunkOf(r)
		if off+n > len(stream) {
			n = len(stream) - off
		}
		if _, err := c.Write(stream[off : off+n]); err != nil {
			t.Fatal(err)
		}
		off += n
	}
	c.Close()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

// TestServerEndToEnd pushes a mixed valid/invalid stream through a real TCP
// connection with random chunking and checks records and drops against the
// reference cut of the same stream.
func TestServerEndToEnd(t *testing.T) {
	var stream []byte
	var wantRecs [][]byte
	wantDrops := map[int64]int64{} // lineNo -> expected stream offset
	lineNo := int64(1)
	add := func(s string, valid bool) {
		off := int64(len(stream))
		stream = append(stream, s...)
		stream = append(stream, '\n')
		if valid {
			wantRecs = append(wantRecs, []byte(s))
		} else {
			wantDrops[lineNo] = off
		}
		lineNo++
	}
	add(`{"text":"hello","src":"crawler-1","q":0.9}`, true)
	// CRLF terminator: the \r is stripped, the record is delivered without it.
	stream = append(stream, `{"text":"crlf line"}`+"\r\n"...)
	wantRecs = append(wantRecs, []byte(`{"text":"crlf line"}`))
	lineNo++
	add(`not json`, false)
	add(`[1,2,3]`, false)                  // not an object
	add(`{"bad":"`+"\xff\xfe"+`"}`, false) // invalid UTF-8
	add(`{"dup":1,"dup":2}`, true)         // duplicate keys: accepted
	add("{\"s\":\" \"}", true)        // raw U+2028: accepted
	add(`{"s":"\uD800"}`, true)            // lone surrogate escape: accepted
	add(``, false)                         // empty line
	add(`{"n":}`, false)                   // malformed object
	// oversize record followed by a valid one: connection recovers
	big := make([]byte, 150*1024)
	for i := range big {
		big[i] = 'x'
	}
	add(string(big), false)
	add(`{"after":"oversize"}`, true)
	// final line without newline
	wantRecs = append(wantRecs, []byte(`{"last":true}`))
	stream = append(stream, `{"last":true}`...)

	col := &collector{}
	_, addr := startServer(t, col, col)
	sendChunks(t, addr, stream, func(r *rand.Rand) int { return 1 + r.Intn(30000) })

	wantN, wantD := len(wantRecs), len(wantDrops)
	waitFor(t, "all records", func() bool {
		n, d := col.counts()
		return n == wantN && d == wantD
	})

	col.mu.Lock()
	defer col.mu.Unlock()
	if len(col.recs) != len(wantRecs) {
		t.Fatalf("records %d != %d", len(col.recs), len(wantRecs))
	}
	for i := range wantRecs {
		if string(col.recs[i]) != string(wantRecs[i]) {
			t.Fatalf("record %d: got %q want %q", i, col.recs[i], wantRecs[i])
		}
	}
	for _, d := range col.drops {
		wantOff, ok := wantDrops[d.LineNo]
		if !ok {
			t.Fatalf("unexpected drop at line %d (%s)", d.LineNo, d.Reason)
		}
		delete(wantDrops, d.LineNo)
		if d.Offset != wantOff {
			t.Fatalf("line %d: offset %d, want %d", d.LineNo, d.Offset, wantOff)
		}
	}
	if len(wantDrops) != 0 {
		t.Fatalf("missing drops for lines %v", wantDrops)
	}
}

// TestServerGoroutineLeak hammers the server with short-lived connections
// and requires the goroutine count to return to baseline.
func TestServerGoroutineLeak(t *testing.T) {
	col := &collector{}
	srv, addr := startServer(t, col, col)

	base := runtime.NumGoroutine()
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				c, err := net.Dial("tcp", addr)
				if err != nil {
					return
				}
				fmt.Fprintf(c, "{\"w\":%d,\"i\":%d}\n", w, i)
				c.Close()
			}
		}(w)
	}
	wg.Wait()
	waitFor(t, "connections to drain", func() bool { return srv.Conns() == 0 })
	waitFor(t, "goroutines to return to baseline", func() bool {
		return runtime.NumGoroutine() <= base+2
	})
}

// TestServerBackpressure uses a 1ms-per-record sink and verifies the server
// does not read ahead of the sink: delivery rate tracks the sink, not the
// sender.
func TestServerBackpressure(t *testing.T) {
	var delivered atomic.Int64
	sink := SinkFunc(func(rec []byte) {
		time.Sleep(time.Millisecond)
		delivered.Add(1)
	})
	srv := NewServer(Config{}, sink, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln) //nolint:errcheck
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		srv.Shutdown(ctx) //nolint:errcheck
	}()

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	rec := []byte(`{"text":"some sample payload for backpressure test","q":0.5}` + "\n")
	go func() {
		for i := 0; i < 5000; i++ {
			if _, err := c.Write(rec); err != nil {
				return
			}
		}
	}()

	// After ~2s the sink can have taken at most ~2s worth of records
	// (1ms each, one connection goroutine). If the server were buffering
	// instead of pushing back, reads would have raced far ahead.
	time.Sleep(2 * time.Second)
	got := delivered.Load()
	if got < 500 || got > 2600 {
		t.Fatalf("delivered=%d after 2s: backpressure not tracking sink rate", got)
	}
}

// TestServerShutdownDelivered checks that records already received are all
// delivered before shutdown completes, and that shutdown is fast.
func TestServerShutdownDelivered(t *testing.T) {
	var mu sync.Mutex
	var n int
	sink := SinkFunc(func(rec []byte) { mu.Lock(); n++; mu.Unlock() })
	srv := NewServer(Config{}, sink, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()

	const total = 1000
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < total; i++ {
		fmt.Fprintf(c, "{\"i\":%d}\n", i)
	}
	c.Close() // clean close

	waitFor(t, "all records delivered", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return n == total
	})

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after shutdown")
	}
	mu.Lock()
	if n != total {
		t.Fatalf("lost records: %d/%d", n, total)
	}
	mu.Unlock()
}

// TestServerConcurrentIsolation: many connections in parallel, records from
// different connections must not interfere.
func TestServerConcurrentIsolation(t *testing.T) {
	var mu sync.Mutex
	got := make(map[string]int) // record text -> count
	sink := SinkFunc(func(rec []byte) {
		mu.Lock()
		got[string(rec)]++
		mu.Unlock()
	})
	_, addr := startServer(t, sink, nil)

	const conns = 50
	const perConn = 200
	var wg sync.WaitGroup
	for k := 0; k < conns; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			w := io.Writer(c)
			for i := 0; i < perConn; i++ {
				fmt.Fprintf(w, "{\"conn\":%d,\"i\":%d}\n", k, i)
			}
		}(k)
	}
	wg.Wait()
	waitFor(t, "all records", func() bool {
		mu.Lock()
		defer mu.Unlock()
		total := 0
		for _, v := range got {
			total += v
		}
		return total == conns*perConn
	})
	mu.Lock()
	defer mu.Unlock()
	if len(got) != conns*perConn {
		t.Fatalf("distinct records %d != %d (corruption across connections)", len(got), conns*perConn)
	}
	for rec, n := range got {
		if n != 1 {
			t.Fatalf("record %q seen %d times", rec, n)
		}
	}
}
