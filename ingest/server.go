package ingest

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// Default limits.
const (
	DefaultMaxLineBytes = 100 * 1024 // records larger than 100KB are dropped
	DefaultReadBufBytes = 64 * 1024  // per-connection read buffer
)

// Config tunes a Server.
type Config struct {
	MaxLineBytes int // maximum record size; DefaultMaxLineBytes if zero
	ReadBufBytes int // per-connection read buffer; DefaultReadBufBytes if zero
}

func (c Config) withDefaults() Config {
	if c.MaxLineBytes <= 0 {
		c.MaxLineBytes = DefaultMaxLineBytes
	}
	if c.ReadBufBytes <= 0 {
		c.ReadBufBytes = DefaultReadBufBytes
	}
	return c
}

// ErrClosed is returned by Serve after Shutdown.
var ErrClosed = errors.New("ingest: server closed")

// Server accepts connections and feeds each byte stream through a Splitter,
// delivering validated records to the Sink and reporting dropped records.
//
// Concurrency model: exactly one goroutine per connection, plus the accept
// goroutine. No per-record goroutines, no internal queues: memory per
// connection is bounded by the read buffer plus at most MaxLineBytes of
// pending line.
type Server struct {
	cfg   Config
	sink  Sink
	drops DropReporter

	ln     net.Listener
	closed atomic.Bool

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

// NewServer creates a Server. drops may be nil (drops are then only counted).
func NewServer(cfg Config, sink Sink, drops DropReporter) *Server {
	return &Server{
		cfg:   cfg.withDefaults(),
		sink:  sink,
		drops: drops,
		conns: make(map[net.Conn]struct{}),
	}
}

// Addr returns the listener address, or nil before Serve.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Serve accepts connections until Shutdown is called or the listener fails.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()

	for {
		c, err := ln.Accept()
		if err != nil {
			if s.closed.Load() {
				s.wg.Wait()
				return ErrClosed
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			s.wg.Wait()
			return err
		}
		s.mu.Lock()
		if s.closed.Load() {
			s.mu.Unlock()
			c.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serveConn(c)
	}
}

// Shutdown stops accepting, closes every open connection and waits for the
// connection goroutines to finish. Records already read from the sockets
// have already been delivered to the Sink synchronously, so nothing complete
// is lost; a partial final line without terminator is only delivered when
// the peer closed the connection cleanly (EOF), not on local shutdown.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closed.Store(true)
	s.mu.Lock()
	if s.ln != nil {
		s.ln.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait blocks until all connection goroutines have exited. It does not close
// the listener; call Shutdown first.
func (s *Server) Wait() { s.wg.Wait() }

// Conns returns the number of currently tracked connections.
func (s *Server) Conns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func (s *Server) serveConn(c net.Conn) {
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.wg.Done()
	}()

	cfg := s.cfg
	sink := s.sink
	drops := s.drops

	split := NewSplitter(cfg.MaxLineBytes,
		func(line []byte, lineNo, offset int64) {
			if err := Validate(line); err != nil {
				if drops != nil {
					drops.ReportDrop(Drop{LineNo: lineNo, Offset: offset, Reason: dropReason(err)})
				}
				return
			}
			sink.WriteRecord(line)
		},
		func(lineNo, offset int64) {
			if drops != nil {
				drops.ReportDrop(Drop{LineNo: lineNo, Offset: offset, Reason: "oversize"})
			}
		},
	)

	buf := make([]byte, cfg.ReadBufBytes)
	for {
		n, err := c.Read(buf)
		if n > 0 {
			split.Write(buf[:n])
		}
		if err != nil {
			if err == io.EOF {
				// Clean close: the final line may have no terminator.
				split.Close()
			}
			return
		}
	}
}
