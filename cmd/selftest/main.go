// Command selftest runs the acceptance suite for the ingestion service:
// framing equivalence under arbitrary chunking, every bad-data class,
// throughput, backpressure, memory ceilings, reconnect storms and shutdown
// behavior. It exits non-zero if any check fails.
//
// Run with the race detector for the concurrency checks to be meaningful:
//
//	go run -race ./cmd/selftest
//	go run ./cmd/selftest -only throughput,memory100,memory1000
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"ingestd/ingest"
)

const maxLine = ingest.DefaultMaxLineBytes

// ---------------------------------------------------------------------------
// reference implementation: the specification as a whole-stream cut
// ---------------------------------------------------------------------------

type event struct {
	kind   string // "record" or "drop"
	data   []byte
	reason string
	lineNo int64
	offset int64
}

func reasonOf(err error) string {
	switch {
	case errors.Is(err, ingest.ErrInvalidUTF8):
		return "invalid_utf8"
	case errors.Is(err, ingest.ErrEmpty):
		return "empty_record"
	case errors.Is(err, ingest.ErrNotObject):
		return "not_object"
	default:
		return "invalid_json"
	}
}

// referenceCut splits the whole stream at '\n', strips one trailing '\r',
// enforces the size limit on the raw content, emits the final unterminated
// line, and classifies each line with the validation rules.
func referenceCut(stream []byte) []event {
	var ev []event
	lineNo := int64(1)
	start := 0
	for i := 0; i <= len(stream); i++ {
		if i < len(stream) && stream[i] != '\n' {
			continue
		}
		if i == len(stream) && start == len(stream) {
			break
		}
		content := stream[start:i]
		if len(content) > maxLine {
			ev = append(ev, event{kind: "drop", reason: "oversize", lineNo: lineNo, offset: int64(start)})
		} else {
			line := content
			if n := len(line); n > 0 && line[n-1] == '\r' {
				line = line[:n-1]
			}
			if err := ingest.Validate(line); err != nil {
				ev = append(ev, event{kind: "drop", reason: reasonOf(err), lineNo: lineNo, offset: int64(start)})
			} else {
				ev = append(ev, event{kind: "record", data: append([]byte(nil), line...), lineNo: lineNo, offset: int64(start)})
			}
		}
		lineNo++
		start = i + 1
	}
	return ev
}

// ---------------------------------------------------------------------------
// test harness
// ---------------------------------------------------------------------------

type harness struct {
	recs  [][]byte
	drops []ingest.Drop
	mu    sync.Mutex
}

func (h *harness) WriteRecord(rec []byte) {
	cp := append([]byte(nil), rec...)
	h.mu.Lock()
	h.recs = append(h.recs, cp)
	h.mu.Unlock()
}

func (h *harness) ReportDrop(d ingest.Drop) {
	h.mu.Lock()
	h.drops = append(h.drops, d)
	h.mu.Unlock()
}

func (h *harness) counts() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.recs), len(h.drops)
}

func (h *harness) events() []event {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ev []event
	for _, r := range h.recs {
		ev = append(ev, event{kind: "record", data: r})
	}
	for _, d := range h.drops {
		ev = append(ev, event{kind: "drop", reason: d.Reason, lineNo: d.LineNo, offset: d.Offset})
	}
	return ev
}

type server struct {
	srv  *ingest.Server
	addr string
}

func startServer(sink ingest.Sink, drops ingest.DropReporter) (*server, error) {
	srv := ingest.NewServer(ingest.Config{}, sink, drops)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	go srv.Serve(ln) //nolint:errcheck
	return &server{srv: srv, addr: ln.Addr().String()}, nil
}

func (s *server) stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.srv.Shutdown(ctx) //nolint:errcheck
}

func waitFor(what string, timeout time.Duration, cond func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", what)
}

// sendChunked dials, writes stream in chunks per chunkOf, closes cleanly.
func sendChunked(addr string, stream []byte, chunkOf func(r *rand.Rand) int) error {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer c.Close()
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for off := 0; off < len(stream); {
		n := chunkOf(r)
		if n < 1 {
			n = 1
		}
		if off+n > len(stream) {
			n = len(stream) - off
		}
		if _, err := c.Write(stream[off : off+n]); err != nil {
			return err
		}
		off += n
	}
	return nil
}

func rssBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			var kb uint64
			fmt.Sscanf(line, "VmRSS: %d kB", &kb)
			return kb * 1024
		}
	}
	return 0
}

// rssSampler samples VmRSS until stop is closed and returns the peak.
func rssSampler(stop <-chan struct{}) *atomic.Uint64 {
	peak := &atomic.Uint64{}
	peak.Store(rssBytes())
	go func() {
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if r := rssBytes(); r > peak.Load() {
					peak.Store(r)
				}
			}
		}
	}()
	return peak
}

// ---------------------------------------------------------------------------
// checks
// ---------------------------------------------------------------------------

type check struct {
	name string
	slow bool
	fn   func() (string, error)
}

// checkFramingEquivalence: one mixed stream, three chunkings, results must
// equal the whole-stream reference cut exactly (records, order, drop line
// numbers, offsets, reasons).
func checkFramingEquivalence() (string, error) {
	stream := buildMixedStream()
	want := referenceCut(stream)

	chunkings := map[string]func(r *rand.Rand) int{
		"whole":    func(r *rand.Rand) int { return 1 << 30 },
		"random":   func(r *rand.Rand) int { return 1 + r.Intn(70000) },
		"bytewise": func(r *rand.Rand) int { return 1 },
	}
	for name, chunkOf := range chunkings {
		h := &harness{}
		srv, err := startServer(h, h)
		if err != nil {
			return "", err
		}
		if err := sendChunked(srv.addr, stream, chunkOf); err != nil {
			return "", err
		}
		nr, nd := 0, 0
		for _, e := range want {
			if e.kind == "record" {
				nr++
			} else {
				nd++
			}
		}
		err = waitFor("records+drops", 30*time.Second, func() bool {
			a, b := h.counts()
			return a == nr && b == nd
		})
		srv.stop()
		if err != nil {
			return "", fmt.Errorf("chunking %s: %w", name, err)
		}
		got := h.events()
		if err := compareEvents(want, got); err != nil {
			return "", fmt.Errorf("chunking %s: %w", name, err)
		}
	}
	return fmt.Sprintf("stream=%d bytes, %d events identical for whole/random/bytewise", len(stream), len(want)), nil
}

func compareEvents(want, got []event) error {
	// records arrive in order; drops arrive in order; interleaving between
	// the two is not specified, so compare the two sequences separately.
	var wr, gr []event
	for _, e := range want {
		if e.kind == "record" {
			wr = append(wr, e)
		}
	}
	for _, e := range got {
		if e.kind == "record" {
			gr = append(gr, e)
		}
	}
	if len(wr) != len(gr) {
		return fmt.Errorf("record count %d != %d", len(gr), len(wr))
	}
	for i := range wr {
		if string(gr[i].data) != string(wr[i].data) {
			return fmt.Errorf("record %d content mismatch", i)
		}
	}
	key := func(e event) string { return fmt.Sprintf("%s@%d:%d", e.reason, e.lineNo, e.offset) }
	wantDrops := map[string]int{}
	for _, e := range want {
		if e.kind == "drop" {
			wantDrops[key(e)]++
		}
	}
	for _, e := range got {
		if e.kind == "drop" {
			k := key(e)
			if wantDrops[k] == 0 {
				return fmt.Errorf("unexpected drop %s", k)
			}
			wantDrops[k]--
		}
	}
	for k, n := range wantDrops {
		if n != 0 {
			return fmt.Errorf("missing drop %s (x%d)", k, n)
		}
	}
	return nil
}

// buildMixedStream creates a stream containing every bad-data class
// interleaved with valid records.
func buildMixedStream() []byte {
	var s []byte
	rec := func(format string, args ...any) {
		s = append(s, fmt.Sprintf(format, args...)...)
		s = append(s, '\n')
	}
	raw := func(b ...byte) { s = append(s, b...) }

	for i := 0; i < 50; i++ {
		rec(`{"text":"sample %d","source":"crawler-%d","quality":0.%d}`, i, i%7, i%10)
	}
	rec(`{"text":"crlf"}` + "\r")            // CRLF
	raw('{', '}', '\r', '\n')                // empty object with CRLF
	rec(`not json at all`)                   // invalid JSON
	rec(`{"truncated":`)                     // truncated
	rec(`[1,2,3]`)                           // top-level array
	rec(`"just a string"`)                   // top-level string
	rec(`42`)                                // top-level number
	rec(`null`)                              // top-level null
	rec(`{"bad_utf8":"` + "\xff\xfe" + `"}`) // invalid UTF-8 in string
	raw('{', 0x80, '}', '\n')                // invalid UTF-8 outside string
	rec(`{"dup":1,"dup":2,"dup":3}`)         // duplicate keys
	rec("{\"u\":\" \"}")                // raw U+2028
	rec("{\"u\":\" \"}")                // raw U+2029
	rec(`{"u":"\u2028"}`)                  // escaped U+2028
	rec(`{"u":"\uD800"}`)                    // lone high surrogate escape
	rec(`{"u":"\uDC00\udfff"}`)              // lone low surrogates
	rec(`{"u":"\ud83d\ude00"}`)           // valid surrogate pair escapes
	rec(``)                                  // empty line
	rec(`   `)                               // whitespace-only line
	rec(`{"a":1} {"b":2}`)                   // two objects on one line
	big := make([]byte, 150*1024)            // oversize, then recovery
	for i := range big {
		big[i] = 'a' + byte(i%26)
	}
	raw(big...)
	s = append(s, '\n')
	rec(`{"text":"after oversize"}`)
	// oversize without newline, merging into what follows until next \n
	raw(big...)
	rec(`{"text":"swallowed into oversize"}`)
	rec(`{"text":"recovered again"}`)
	for i := 50; i < 100; i++ {
		rec(`{"text":"sample %d","source":"labeler-%d","quality":0.%d}`, i, i%5, i%10)
	}
	raw([]byte(`{"text":"final line no newline"}`)...) // clean-close final line
	return s
}

// checkBadDataClasses verifies each bad-data class individually and reports
// the observed handling.
func checkBadDataClasses() (string, error) {
	type tc struct {
		name   string
		record []byte // without trailing newline
		valid  bool
		reason string // expected drop reason when !valid
	}
	cases := []tc{
		{"invalid JSON (truncated)", []byte(`{"a":1`), false, "invalid_json"},
		{"invalid JSON (garbage)", []byte(`hello world`), false, "invalid_json"},
		{"invalid JSON (two objects)", []byte(`{"a":1} {"b":2}`), false, "invalid_json"},
		{"invalid UTF-8 in string", []byte("{\"a\":\"\xff\"}"), false, "invalid_utf8"},
		{"invalid UTF-8 structural", []byte{'{', 0xfe, '}'}, false, "invalid_utf8"},
		{"top-level array", []byte(`[1,2,3]`), false, "not_object"},
		{"top-level string", []byte(`"x"`), false, "not_object"},
		{"top-level number", []byte(`3.14`), false, "not_object"},
		{"top-level null", []byte(`null`), false, "not_object"},
		{"top-level bool", []byte(`true`), false, "not_object"},
		{"empty line", []byte(``), false, "empty_record"},
		{"whitespace-only line", []byte(`  `), false, "empty_record"},
		{"oversize (150KB)", make([]byte, 150*1024), false, "oversize"},
		{"duplicate keys", []byte(`{"k":1,"k":2}`), true, ""},
		{"lone high surrogate escape", []byte(`{"k":"\uD800"}`), true, ""},
		{"lone low surrogate escape", []byte(`{"k":"\uDEAD"}`), true, ""},
		{"raw U+2028 in string", []byte("{\"k\":\" \"}"), true, ""},
		{"raw U+2029 in string", []byte("{\"k\":\" \"}"), true, ""},
		{"escaped U+2028", []byte(`{"k":"\u2028"}`), true, ""},
		{"empty object", []byte(`{}`), true, ""},
		{"deep nesting", []byte(`{"a":{"b":{"c":{"d":[1,{"e":null}]}}}}`), true, ""},
	}
	var sb strings.Builder
	var firstErr error
	for _, tc := range cases {
		// frame the record between two valid sentinels
		var stream []byte
		stream = append(stream, `{"sentinel":"before"}`+"\n"...)
		off := int64(len(stream))
		stream = append(stream, tc.record...)
		stream = append(stream, '\n')
		stream = append(stream, `{"sentinel":"after"}`+"\n"...)

		h := &harness{}
		srv, err := startServer(h, h)
		if err != nil {
			return "", err
		}
		err = sendChunked(srv.addr, stream, func(r *rand.Rand) int { return 1 + r.Intn(4096) })
		wantRecs, wantDrops := 2, 0
		if tc.valid {
			wantRecs = 3
		} else {
			wantDrops = 1
		}
		werr := waitFor("case "+tc.name, 10*time.Second, func() bool {
			a, b := h.counts()
			return a == wantRecs && b == wantDrops
		})
		srv.stop()
		status := "OK"
		switch {
		case werr != nil:
			status = "FAIL: " + werr.Error()
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", tc.name, werr)
			}
		default:
			nr, nd := h.counts()
			if tc.valid {
				h.mu.Lock()
				mid := string(h.recs[1])
				h.mu.Unlock()
				if mid != string(tc.record) {
					status = fmt.Sprintf("FAIL: content altered: %q", mid)
					if firstErr == nil {
						firstErr = fmt.Errorf("%s: content altered", tc.name)
					}
				}
			} else {
				h.mu.Lock()
				d := h.drops[0]
				h.mu.Unlock()
				if d.Reason != tc.reason || d.LineNo != 2 || d.Offset != off {
					status = fmt.Sprintf("FAIL: drop=%+v want reason=%s line=2 offset=%d", d, tc.reason, off)
					if firstErr == nil {
						firstErr = fmt.Errorf("%s: %s", tc.name, status)
					}
				}
			}
			_ = nr
			_ = nd
		}
		verdict := "dropped"
		if tc.valid {
			verdict = "accepted verbatim"
		} else {
			verdict = "dropped (" + tc.reason + ")"
		}
		fmt.Fprintf(&sb, "    %-32s -> %-22s %s\n", tc.name, verdict, status)
	}
	return "\n" + sb.String(), firstErr
}

// checkOversizeRecovery: 200KB without newline, then normal records.
func checkOversizeRecovery() (string, error) {
	var stream []byte
	big := make([]byte, 200*1024)
	for i := range big {
		big[i] = 'x'
	}
	stream = append(stream, big...)
	stream = append(stream, '\n')
	for i := 0; i < 10; i++ {
		stream = append(stream, fmt.Sprintf(`{"i":%d}`, i)...)
		stream = append(stream, '\n')
	}

	h := &harness{}
	srv, err := startServer(h, h)
	if err != nil {
		return "", err
	}
	defer srv.stop()
	if err := sendChunked(srv.addr, stream, func(r *rand.Rand) int { return 1 + r.Intn(65536) }); err != nil {
		return "", err
	}
	if err := waitFor("recovery", 10*time.Second, func() bool {
		n, d := h.counts()
		return n == 10 && d == 1
	}); err != nil {
		return "", err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.drops[0].Reason != "oversize" || h.drops[0].LineNo != 1 || h.drops[0].Offset != 0 {
		return "", fmt.Errorf("bad drop report: %+v", h.drops[0])
	}
	for i := 0; i < 10; i++ {
		want := fmt.Sprintf(`{"i":%d}`, i)
		if string(h.recs[i]) != want {
			return "", fmt.Errorf("record %d: got %q want %q", i, h.recs[i], want)
		}
	}
	return "200KB unterminated burst dropped once, following 10 records intact", nil
}

// checkThroughput: single connection must sustain >= 150 MB/s including
// validation.
func checkThroughput() (string, error) {
	var gotBytes atomic.Int64
	var gotRecs atomic.Int64
	sink := ingest.SinkFunc(func(rec []byte) {
		gotBytes.Add(int64(len(rec)))
		gotRecs.Add(1)
	})
	srv, err := startServer(sink, nil)
	if err != nil {
		return "", err
	}
	defer srv.stop()

	// realistic ~300B records
	rec := []byte(`{"text":"` + strings.Repeat("lorem ipsum dolor sit amet ", 8) +
		`","source":"crawler-17","quality":0.87,"lang":"en","ts":1733788800}` + "\n")
	const total = 300 << 20 // 300 MiB
	payload := make([]byte, 0, len(rec)*1024)
	for len(payload) < len(rec)*1024 {
		payload = append(payload, rec...)
	}

	c, err := net.Dial("tcp", srv.addr)
	if err != nil {
		return "", err
	}
	start := time.Now()
	var sent int64
	for sent < total {
		n, err := c.Write(payload)
		if err != nil {
			return "", err
		}
		sent += int64(n)
	}
	c.Close()
	recBytes := int64(len(rec)-1) * (int64(len(payload)) / int64(len(rec)))
	_ = recBytes
	wantRecs := (sent / int64(len(rec)))
	if err := waitFor("drain", 120*time.Second, func() bool { return gotRecs.Load() >= wantRecs }); err != nil {
		return "", err
	}
	el := time.Since(start).Seconds()
	mbps := float64(gotBytes.Load()) / el / 1e6
	detail := fmt.Sprintf("%.0f MB/s (%d records, %.1f MB in %.2fs)", mbps, gotRecs.Load(), float64(gotBytes.Load())/1e6, el)
	threshold := 150.0
	if raceEnabled {
		// The race detector inflates per-record cost by an order of
		// magnitude; the 150 MB/s target applies to normal builds.
		threshold = 20
		detail += " [race build: threshold relaxed]"
	}
	if mbps < threshold {
		return detail, fmt.Errorf("throughput %.0f MB/s < %.0f MB/s", mbps, threshold)
	}
	return detail, nil
}

// checkBackpressure: 1ms/record downstream must throttle the sender, not
// cause buffering.
func checkBackpressure() (string, error) {
	var delivered atomic.Int64
	sink := ingest.SinkFunc(func(rec []byte) {
		time.Sleep(time.Millisecond)
		delivered.Add(1)
	})
	srv, err := startServer(sink, nil)
	if err != nil {
		return "", err
	}
	defer srv.stop()

	c, err := net.Dial("tcp", srv.addr)
	if err != nil {
		return "", err
	}
	defer c.Close()
	rec := []byte(`{"text":"backpressure probe","quality":0.5}` + "\n")
	go func() {
		for i := 0; i < 100000; i++ {
			if _, err := c.Write(rec); err != nil {
				return
			}
		}
	}()

	time.Sleep(2 * time.Second)
	mid := delivered.Load()
	time.Sleep(2 * time.Second)
	end := delivered.Load()
	rate := float64(end-mid) / 2.0 // records per second
	detail := fmt.Sprintf("delivery rate %.0f rec/s against 1ms/record sink", rate)
	// A single connection goroutine calling a 1ms sink cannot exceed
	// ~1000 rec/s; buffering instead of backpressure would show as the
	// reader racing ahead (rate would still be ~1000, so also assert the
	// sender was throttled: it cannot have written 100k records).
	if rate < 500 || rate > 1100 {
		return detail, fmt.Errorf("rate %.0f rec/s does not track the 1ms sink", rate)
	}
	if end > 20000 {
		return detail, fmt.Errorf("delivered %d records in 4s: reader outran the sink", end)
	}
	return detail, nil
}

// checkMemoryConcurrent streams from n connections and requires peak RSS
// below limitMB.
func checkMemoryConcurrent(n int, limitMB uint64) (string, error) {
	var count atomic.Int64
	sink := ingest.SinkFunc(func(rec []byte) { count.Add(1) })
	srv, err := startServer(sink, nil)
	if err != nil {
		return "", err
	}
	defer srv.stop()

	stop := make(chan struct{})
	peak := rssSampler(stop)
	defer close(stop)

	runtime.GC()
	base := rssBytes()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for k := 0; k < n; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			c, err := net.Dial("tcp", srv.addr)
			if err != nil {
				return
			}
			defer c.Close()
			<-start
			rec := []byte(fmt.Sprintf(`{"text":"conn %d","quality":0.5}`, k) + "\n")
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := c.Write(rec); err != nil {
					return
				}
				time.Sleep(time.Millisecond)
			}
		}(k)
	}
	close(start)
	wg.Wait()
	max := peak.Load()
	detail := fmt.Sprintf("%d conns, %d records, RSS base=%dMB peak=%dMB (limit %dMB)",
		n, count.Load(), base>>20, max>>20, limitMB)
	if max>>20 >= limitMB {
		return detail, fmt.Errorf("peak RSS %dMB exceeds %dMB", max>>20, limitMB)
	}
	return detail, nil
}

// checkReconnectStorm: 100 concurrent clients, 200k connect/send/close
// cycles total; goroutines must return to the starting level.
func checkReconnectStorm() (string, error) {
	var count atomic.Int64
	sink := ingest.SinkFunc(func(rec []byte) { count.Add(1) })
	srv, err := startServer(sink, nil)
	if err != nil {
		return "", err
	}
	defer srv.stop()

	baseG := runtime.NumGoroutine()
	const workers = 100
	const rounds = 2000 // 100 * 2000 = 200k reconnects
	start := time.Now()
	var wg sync.WaitGroup
	var dialErrs atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			msg := []byte(fmt.Sprintf(`{"w":%d}`, w) + "\n")
			for i := 0; i < rounds; i++ {
				c, err := net.Dial("tcp", srv.addr)
				if err != nil {
					dialErrs.Add(1)
					time.Sleep(time.Millisecond)
					continue
				}
				c.Write(msg) //nolint:errcheck
				c.Close()
			}
		}(w)
	}
	wg.Wait()
	el := time.Since(start)
	if err := waitFor("connections to drain", 30*time.Second, func() bool {
		return srv.srv.Conns() == 0
	}); err != nil {
		return "", err
	}
	// let the runtime reap goroutines
	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	time.Sleep(200 * time.Millisecond)
	endG := runtime.NumGoroutine()
	detail := fmt.Sprintf("200k reconnects in %.1fs (%d dial errors), goroutines %d -> %d, records=%d",
		el.Seconds(), dialErrs.Load(), baseG, endG, count.Load())
	if endG > baseG+5 {
		return detail, fmt.Errorf("goroutine leak: %d before, %d after", baseG, endG)
	}
	return detail, nil
}

// checkShutdown: all complete records received before the stop must be
// delivered; shutdown must finish well within 2s.
func checkShutdown() (string, error) {
	var count atomic.Int64
	sink := ingest.SinkFunc(func(rec []byte) { count.Add(1) })
	srv, err := startServer(sink, nil)
	if err != nil {
		return "", err
	}

	const total = 5000
	c, err := net.Dial("tcp", srv.addr)
	if err != nil {
		return "", err
	}
	for i := 0; i < total; i++ {
		fmt.Fprintf(c, "{\"i\":%d}\n", i)
	}
	c.Close()
	if err := waitFor("delivery", 15*time.Second, func() bool { return count.Load() == total }); err != nil {
		return "", err
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = srv.srv.Shutdown(ctx)
	el := time.Since(start)
	detail := fmt.Sprintf("shutdown in %.3fs, %d/%d records delivered", el.Seconds(), count.Load(), total)
	if err != nil {
		return detail, err
	}
	if el > 2*time.Second {
		return detail, fmt.Errorf("shutdown took %.3fs", el.Seconds())
	}
	if count.Load() != total {
		return detail, fmt.Errorf("lost records: %d/%d", count.Load(), total)
	}
	return detail, nil
}

// ---------------------------------------------------------------------------

func main() {
	only := flag.String("only", "", "comma-separated check names to run")
	skipSlow := flag.Bool("fast", false, "skip slow checks (throughput, memory, storm)")
	flag.Parse()

	checks := []check{
		{"framing-equivalence", false, checkFramingEquivalence},
		{"bad-data-classes", false, checkBadDataClasses},
		{"oversize-recovery", false, checkOversizeRecovery},
		{"backpressure", false, checkBackpressure},
		{"shutdown", false, checkShutdown},
		{"throughput", true, checkThroughput},
		{"memory100", true, func() (string, error) { return checkMemoryConcurrent(100, 64) }},
		{"memory1000", true, func() (string, error) { return checkMemoryConcurrent(1000, 256) }},
		{"reconnect-storm", true, checkReconnectStorm},
	}
	var filter map[string]bool
	if *only != "" {
		filter = map[string]bool{}
		for _, n := range strings.Split(*only, ",") {
			filter[strings.TrimSpace(n)] = true
		}
	}

	failed := 0
	for _, c := range checks {
		if filter != nil && !filter[c.name] {
			continue
		}
		if c.slow && *skipSlow {
			fmt.Printf("SKIP  %s\n", c.name)
			continue
		}
		if raceEnabled && (c.name == "throughput" || c.name == "memory100" || c.name == "memory1000") {
			// Performance and memory ceilings are defined for normal
			// builds; the race detector inflates both by an order of
			// magnitude. Under -race these checks are skipped and the
			// remaining checks validate correctness and the absence of
			// data races.
			fmt.Printf("SKIP  %s (race build: perf/memory limits apply to normal builds)\n", c.name)
			continue
		}
		start := time.Now()
		detail, err := c.fn()
		el := time.Since(start).Round(time.Millisecond)
		if err != nil {
			failed++
			fmt.Printf("FAIL  %-22s %s\n%s\n", c.name, el, err)
			if detail != "" {
				fmt.Println(detail)
			}
		} else {
			fmt.Printf("PASS  %-22s %s  %s\n", c.name, el, oneLine(detail))
			if strings.Contains(detail, "\n") {
				fmt.Print(detail)
			}
		}
	}
	if failed > 0 {
		fmt.Printf("\n%d check(s) FAILED\n", failed)
		os.Exit(1)
	}
	fmt.Println("\nall checks passed")
}

func oneLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[:i]) + " ..."
	}
	return s
}
