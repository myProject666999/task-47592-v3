// Package ingest implements the byte-stream framing, validation and
// connection management for the line-delimited JSON ingestion service.
package ingest

import "bytes"

// Splitter turns an arbitrary byte stream into lines (records).
//
// Framing rules:
//   - A record is terminated by '\n'. A single '\r' immediately before the
//     '\n' is stripped (CRLF support). The terminator is not part of the
//     record.
//   - On Close, any pending bytes are emitted as the final record even
//     without a trailing newline (clean connection close).
//   - A record whose content (excluding the '\n' terminator, including a
//     possible '\r') exceeds maxLine bytes is oversize: it is dropped once
//     via onOversize, every byte up to and including the next '\n' is
//     discarded, and framing resumes cleanly on the following line.
//
// The result depends only on the byte sequence, never on how the bytes were
// chunked into Write calls.
//
// The slice passed to onLine aliases internal buffers (or the caller's Write
// buffer) and must not be retained after the callback returns.
type Splitter struct {
	maxLine int

	pending   []byte // accumulated partial line (only when a line spans Writes)
	lineNo    int64  // 1-based number of the line currently being accumulated
	lineStart int64  // stream offset of the first byte of the current line
	off       int64  // stream offset just past all consumed bytes
	oversize  bool   // discarding the remainder of an oversize line

	onLine     func(line []byte, lineNo, offset int64)
	onOversize func(lineNo, offset int64)
}

// NewSplitter creates a Splitter. maxLine is the maximum record size in
// bytes; records larger than maxLine are reported via onOversize and dropped.
func NewSplitter(maxLine int, onLine func(line []byte, lineNo, offset int64), onOversize func(lineNo, offset int64)) *Splitter {
	return &Splitter{
		maxLine:    maxLine,
		lineNo:     1,
		onLine:     onLine,
		onOversize: onOversize,
	}
}

// Write feeds one chunk of the stream. Chunks may be of any size, down to a
// single byte; the emitted lines are identical for every chunking.
func (s *Splitter) Write(p []byte) {
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		seg := p
		hasNL := i >= 0
		if hasNL {
			seg = p[:i]
		}
		adv := len(seg)
		if hasNL {
			adv++
		}

		switch {
		case s.oversize:
			// Discard everything up to and including the next newline.
		case len(s.pending)+len(seg) > s.maxLine:
			// Oversize record: report once, drop pending bytes, discard
			// the rest of this line.
			s.oversize = true
			s.pending = s.pending[:0]
			s.onOversize(s.lineNo, s.lineStart)
		case hasNL && len(s.pending) == 0:
			// Common case: whole line inside this chunk, zero copy.
			s.emit(seg)
		default:
			s.pending = append(s.pending, seg...)
			if hasNL {
				s.emit(s.pending)
				s.pending = s.pending[:0]
			}
		}

		if hasNL {
			s.lineNo++
			s.lineStart = s.off + int64(adv)
			s.oversize = false
		}
		s.off += int64(adv)
		p = p[adv:]
	}
}

// Close flushes a final unterminated line, if any. It must be called at most
// once, when the stream ends cleanly.
func (s *Splitter) Close() {
	if s.oversize {
		return // already reported when the limit was exceeded
	}
	if len(s.pending) > 0 {
		s.emit(s.pending)
		s.pending = nil
	}
}

func (s *Splitter) emit(line []byte) {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	s.onLine(line, s.lineNo, s.lineStart)
}
