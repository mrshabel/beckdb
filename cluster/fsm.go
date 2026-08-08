package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/hashicorp/raft"
	beck "github.com/mrshabel/beckdb"
	beckpb "github.com/mrshabel/beckdb/proto"
	"google.golang.org/protobuf/proto"
)

// record size prefix for snapshotted raft entries
const (
	snapShotRecordSizeLen = 8
)

// encoding format
var (
	enc = binary.LittleEndian
)

// type assertions
var (
	_ raft.FSM         = (*FSM)(nil)
	_ raft.FSMSnapshot = (*fsmSnapshot)(nil)
	_ raft.StreamLayer = (*streamLayer)(nil)
)

// Finite State Machine that connects the raft log to beckdb store
type FSM struct {
	store *beck.BeckDB
}

func newFSM(store *beck.BeckDB) *FSM {
	return &FSM{store: store}
}

// Apply applies a raft log entry to the local beckdb store once a quorum is reached
func (f *FSM) Apply(record *raft.Log) any {
	if record.Type != raft.LogCommand {
		return nil
	}

	command := &beckpb.Command{}
	if err := proto.Unmarshal(record.Data, command); err != nil {
		slog.Error("failed to unmarshal raft command", "index", record.Index, "err", err)
		return err
	}

	switch command.Type {
	case beckpb.CommandType_COMMAND_TYPE_SET:
		if err := f.store.Put(command.Key, command.Value); err != nil {
			slog.Error("store put failed", "key", command.Key, "index", record.Index, "err", err)
			return err
		}
	case beckpb.CommandType_COMMAND_TYPE_DELETE:
		if err := f.store.Delete(command.Key); err != nil {
			slog.Error("store delete failed", "key", command.Key, "index", record.Index, "err", err)
			return err
		}
	default:
		slog.Warn("unknown command type", "type", command.Type, "index", record.Index)
		return fmt.Errorf("unknown command type: %v", command.Type)
	}
	return nil
}

// Snapshot captures the current state of the store for log compaction
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return &fsmSnapshot{store: f.store}, nil
}

// Restore rebuilds the entire store from a non-corrupted snapshot stream
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	var entries []*beckpb.KVEntry
	lenBuf := make([]byte, snapShotRecordSizeLen)

	// read all records and validate before writing to datastore
	// TODO: monitor raft log maximum size to ensure ram is not maxed out
	for {
		if _, err := io.ReadFull(rc, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return fmt.Errorf("read record length: %w", err)
		}

		data := make([]byte, enc.Uint64(lenBuf))
		if _, err := io.ReadFull(rc, data); err != nil {
			return fmt.Errorf("read record data: %w", err)
		}

		entry := &beckpb.KVEntry{}
		if err := proto.Unmarshal(data, entry); err != nil {
			return fmt.Errorf("unmarshal snapshot entry: %w", err)
		}
		entries = append(entries, entry)
	}

	// reset current store and apply entries
	if err := f.store.Reset(); err != nil {
		return fmt.Errorf("reset store: %w", err)
	}
	for _, e := range entries {
		if err := f.store.Put(e.Key, e.Value); err != nil {
			return fmt.Errorf("restore key %q: %w", e.Key, err)
		}
	}

	slog.Info("fsm restore complete", "entries", len(entries))
	return nil
}

// fsmSnapshot holds reference to the underlying store for snapshot interactions
type fsmSnapshot struct {
	store *beck.BeckDB
}

// Persist writes the store data to a raft sink in the format [size-prefix][record bytes] repeatedly
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	lenBuf := make([]byte, snapShotRecordSizeLen)

	err := s.store.Iterate(func(key string, val []byte) error {
		entry := &beckpb.KVEntry{Key: key, Value: val}
		data, err := proto.Marshal(entry)
		if err != nil {
			return fmt.Errorf("marshal entry: %w", err)
		}

		enc.PutUint64(lenBuf, uint64(len(data)))
		if _, err = sink.Write(lenBuf); err != nil {
			return fmt.Errorf("write record length: %w", err)
		}
		if _, err = sink.Write(data); err != nil {
			return fmt.Errorf("write record data: %w", err)
		}
		return nil
	})

	if err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

// Release is invoked when snapshot is completed
func (s *fsmSnapshot) Release() {}

// networking

// streamLayer sets up a tcp listener for internal cluster communication
type streamLayer struct {
	ln net.Listener
}

func newStreamLayer(ln net.Listener) *streamLayer {
	return &streamLayer{ln: ln}
}

// Dial creates a new outgoing connection
func (s *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	return dialer.Dial("tcp", string(address))
}

func (s *streamLayer) Accept() (net.Conn, error) {
	return s.ln.Accept()
}
func (s *streamLayer) Addr() net.Addr {
	return s.ln.Addr()
}
func (s *streamLayer) Close() error {
	return s.ln.Close()
}
