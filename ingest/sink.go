package ingest

// Sink receives validated records. WriteRecord is called synchronously from
// the connection's read loop: a slow Sink slows that connection's reader
// down (TCP backpressure) instead of causing buffering inside the server.
//
// The rec slice aliases internal buffers and is only valid for the duration
// of the call; a Sink that retains records must copy them.
//
// WriteRecord may be called concurrently from different connections. Records
// from a single connection arrive in stream order; there is no ordering
// guarantee across connections.
type Sink interface {
	WriteRecord(rec []byte)
}

// SinkFunc adapts a function to Sink.
type SinkFunc func(rec []byte)

// WriteRecord implements Sink.
func (f SinkFunc) WriteRecord(rec []byte) { f(rec) }

// Drop describes one discarded record.
type Drop struct {
	LineNo int64  // 1-based line number within the connection's stream
	Offset int64  // byte offset of the record's first byte within the stream
	Reason string // "oversize", "invalid_utf8", "invalid_json", "not_object", "empty_record"
}

// DropReporter is notified once for every discarded record.
type DropReporter interface {
	ReportDrop(d Drop)
}

// DropFunc adapts a function to DropReporter.
type DropFunc func(d Drop)

// ReportDrop implements DropReporter.
func (f DropFunc) ReportDrop(d Drop) { f(d) }
