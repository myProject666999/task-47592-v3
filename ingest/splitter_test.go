package ingest

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

type refEvent struct {
	kind   string // "line" or "oversize"
	data   []byte
	lineNo int64
	offset int64
}

// referenceSplit is the deliberately simple specification: cut the whole
// stream at '\n', strip one trailing '\r', enforce the size limit on the
// content (including the '\r'), emit the final unterminated line.
func referenceSplit(stream []byte, maxLine int) []refEvent {
	var ev []refEvent
	lineNo := int64(1)
	start := 0
	for i := 0; i <= len(stream); i++ {
		if i < len(stream) && stream[i] != '\n' {
			continue
		}
		if i == len(stream) && start == len(stream) {
			break // stream ends right after a newline (or is empty)
		}
		content := stream[start:i]
		if len(content) > maxLine {
			ev = append(ev, refEvent{kind: "oversize", lineNo: lineNo, offset: int64(start)})
		} else {
			line := content
			if n := len(line); n > 0 && line[n-1] == '\r' {
				line = line[:n-1]
			}
			ev = append(ev, refEvent{kind: "line", data: line, lineNo: lineNo, offset: int64(start)})
		}
		lineNo++
		start = i + 1
	}
	return ev
}

func runSplitter(t *testing.T, stream []byte, maxLine int, chunkOf func(r *rand.Rand) int, seed int64) []refEvent {
	t.Helper()
	var ev []refEvent
	sp := NewSplitter(maxLine,
		func(line []byte, lineNo, offset int64) {
			cp := append([]byte(nil), line...)
			ev = append(ev, refEvent{kind: "line", data: cp, lineNo: lineNo, offset: offset})
		},
		func(lineNo, offset int64) {
			ev = append(ev, refEvent{kind: "oversize", lineNo: lineNo, offset: offset})
		})
	r := rand.New(rand.NewSource(seed))
	for off := 0; off < len(stream); {
		n := chunkOf(r)
		if n <= 0 {
			n = 1
		}
		if off+n > len(stream) {
			n = len(stream) - off
		}
		sp.Write(stream[off : off+n])
		off += n
	}
	sp.Close()
	return ev
}

func equalEvents(a, b []refEvent) error {
	if len(a) != len(b) {
		return fmt.Errorf("event count %d != %d", len(a), len(b))
	}
	for i := range a {
		if a[i].kind != b[i].kind || a[i].lineNo != b[i].lineNo || a[i].offset != b[i].offset || !bytes.Equal(a[i].data, b[i].data) {
			return fmt.Errorf("event %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
	return nil
}

// TestSplitterChunkingIndependence feeds random streams through the splitter
// in whole, bytewise and random chunkings and requires identical results.
func TestSplitterChunkingIndependence(t *testing.T) {
	const maxLine = 64
	r := rand.New(rand.NewSource(1))
	alphabet := []byte("ab{}\"\r\n\x00\xff\xc3\xa9\\")
	for trial := 0; trial < 300; trial++ {
		n := r.Intn(600)
		stream := make([]byte, n)
		for i := range stream {
			stream[i] = alphabet[r.Intn(len(alphabet))]
		}
		want := referenceSplit(stream, maxLine)

		whole := runSplitter(t, stream, maxLine, func(*rand.Rand) int { return 1 << 30 }, 2)
		if err := equalEvents(want, whole); err != nil {
			t.Fatalf("trial %d whole: %v", trial, err)
		}
		bytewise := runSplitter(t, stream, maxLine, func(*rand.Rand) int { return 1 }, 3)
		if err := equalEvents(want, bytewise); err != nil {
			t.Fatalf("trial %d bytewise: %v", trial, err)
		}
		for _, seed := range []int64{4, 5, 6} {
			rnd := runSplitter(t, stream, maxLine, func(r *rand.Rand) int { return 1 + r.Intn(97) }, seed)
			if err := equalEvents(want, rnd); err != nil {
				t.Fatalf("trial %d random(seed=%d): %v", trial, seed, err)
			}
		}
	}
}

func TestSplitterBasic(t *testing.T) {
	cases := []struct {
		name   string
		stream string
		want   []refEvent
	}{
		{"empty", "", nil},
		{"one line no newline", "abc", []refEvent{{"line", []byte("abc"), 1, 0}}},
		{"one line newline", "abc\n", []refEvent{{"line", []byte("abc"), 1, 0}}},
		{"crlf", "abc\r\ndef\r\n", []refEvent{{"line", []byte("abc"), 1, 0}, {"line", []byte("def"), 2, 5}}},
		{"lone cr kept mid-line", "a\rb\n", []refEvent{{"line", []byte("a\rb"), 1, 0}}},
		{"empty line", "a\n\nb\n", []refEvent{{"line", []byte("a"), 1, 0}, {"line", []byte(""), 2, 2}, {"line", []byte("b"), 3, 3}}},
		{"only newline", "\n", []refEvent{{"line", []byte(""), 1, 0}}},
		{"cr only line", "\r\n", []refEvent{{"line", []byte(""), 1, 0}}},
		{"no trailing newline", "a\nb", []refEvent{{"line", []byte("a"), 1, 0}, {"line", []byte("b"), 2, 2}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runSplitter(t, []byte(tc.stream), 100, func(*rand.Rand) int { return 1 }, 1)
			if err := equalEvents(tc.want, got); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSplitterOversize(t *testing.T) {
	// 200KB without newline, then a normal record: the connection recovers.
	big := bytes.Repeat([]byte("x"), 200*1024)
	stream := append(append([]byte{}, big...), []byte("\n{\"ok\":1}\n{\"ok\":2}")...)
	got := runSplitter(t, stream, 100*1024, func(r *rand.Rand) int { return 1 + r.Intn(5000) }, 7)
	want := []refEvent{
		{kind: "oversize", lineNo: 1, offset: 0},
		{kind: "line", data: []byte(`{"ok":1}`), lineNo: 2, offset: 200*1024 + 1},
		{kind: "line", data: []byte(`{"ok":2}`), lineNo: 3, offset: 200*1024 + 1 + 9},
	}
	if err := equalEvents(want, got); err != nil {
		t.Fatal(err)
	}
}

func TestSplitterOversizeAtEOF(t *testing.T) {
	stream := bytes.Repeat([]byte("y"), 150*1024) // no newline at all
	got := runSplitter(t, stream, 100*1024, func(*rand.Rand) int { return 4096 }, 1)
	want := []refEvent{{kind: "oversize", lineNo: 1, offset: 0}}
	if err := equalEvents(want, got); err != nil {
		t.Fatal(err)
	}
}

func TestSplitterExactLimit(t *testing.T) {
	line := bytes.Repeat([]byte("z"), 100*1024)
	stream := append(append([]byte{}, line...), '\n')
	got := runSplitter(t, stream, 100*1024, func(*rand.Rand) int { return 1 << 30 }, 1)
	if len(got) != 1 || got[0].kind != "line" || len(got[0].data) != 100*1024 {
		t.Fatalf("exactly 100KB must be accepted: %+v", got)
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name string
		rec  string
		want error
	}{
		{"object", `{"a":1}`, nil},
		{"object with whitespace", "  {\"a\":1}\t", nil},
		{"nested", `{"a":{"b":[1,2,{"c":null}]}}`, nil},
		{"duplicate keys", `{"a":1,"a":2}`, nil},
		{"lone surrogate escape", `{"a":"\uD800"}`, nil},
		{"raw U+2028", "{\"a\":\" \"}", nil},
		{"raw U+2029", "{\"a\":\" \"}", nil},
		{"empty object", `{}`, nil},
		{"empty", "", ErrEmpty},
		{"whitespace only", "   ", ErrEmpty},
		{"array", `[1,2,3]`, ErrNotObject},
		{"string", `"hello"`, ErrNotObject},
		{"number", `42`, ErrNotObject},
		{"null", `null`, ErrNotObject},
		{"true", `true`, ErrNotObject},
		{"truncated", `{"a":1`, ErrInvalidJSON},
		{"trailing garbage", `{"a":1} {"b":2}`, ErrInvalidJSON},
		{"bad escape", `{"a":"\x"}`, ErrInvalidJSON},
		{"unescaped control", "{\"a\":\"\x01\"}", ErrInvalidJSON},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Validate([]byte(tc.rec)); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
	t.Run("invalid utf8", func(t *testing.T) {
		if got := Validate([]byte("{\"a\":\"\xff\xfe\"}")); got != ErrInvalidUTF8 {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("invalid utf8 outside string", func(t *testing.T) {
		if got := Validate([]byte{'{', 0x80, '}'}); got != ErrInvalidUTF8 {
			t.Fatalf("got %v", got)
		}
	})
}

// FuzzSplitter checks chunking independence against the reference cut on
// arbitrary byte streams.
func FuzzSplitter(f *testing.F) {
	f.Add([]byte("a\nb\r\n{\"x\":1}\n"))
	f.Add([]byte{})
	f.Add([]byte("\n\n\n"))
	f.Add([]byte{'{', 0xff, '}', '\r', '\n', 'z'})
	f.Fuzz(func(t *testing.T, stream []byte) {
		const maxLine = 64
		want := referenceSplit(stream, maxLine)
		// deterministic pseudo-random chunking derived from the input
		seed := int64(len(stream))*2654435761 + 1
		for _, b := range stream {
			seed = seed*31 + int64(b)
		}
		got := runSplitter(t, stream, maxLine, func(r *rand.Rand) int { return 1 + r.Intn(37) }, seed)
		if err := equalEvents(want, got); err != nil {
			t.Fatalf("stream %q: %v", stream, err)
		}
	})
}
