package archive_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/trie/archive/mpt"
)

type recordReader interface{ Get([]byte) ([]byte, error) }

func recordKey(q mpt.ArchiveQuery) []byte {
	return append(append([]byte{'v'}, q.Path...), q.Version[:]...)
}

// Private one-client RPC over loopback. The verifier has only a net.Conn.
// Only the server goroutine handles versioned bucket reads.
type archiveRPC struct {
	conn                  net.Conn
	done                  chan struct{}
	timeout               time.Duration
	calls, sent, received int
	durations             []int64
}
type rpcReply struct {
	Proofs []mpt.ArchiveProof
	Error  string
}

func startArchiveRPC(db recordReader, delay time.Duration) (*archiveRPC, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer l.Close()
	client, err := net.DialTimeout("tcp4", l.Addr().String(), 5*time.Second)
	if err != nil {
		return nil, err
	}
	server, err := l.Accept()
	if err != nil {
		client.Close()
		return nil, err
	}
	c := &archiveRPC{conn: client, done: make(chan struct{}), timeout: 30 * time.Second}
	go func() {
		defer close(c.done)
		defer server.Close()
		for {
			var qs []mpt.ArchiveQuery
			if _, err := readFrame(server, &qs); err != nil {
				return
			}
			var reply rpcReply
			for _, q := range qs {
				record, err := db.Get(recordKey(q))
				if err != nil {
					reply.Error = err.Error()
					break
				}
				proof, err := mpt.ProveArchiveRecord(q, record)
				if err != nil {
					reply.Error = err.Error()
					break
				}
				reply.Proofs = append(reply.Proofs, proof)
			}
			// One application delay per RPC. Wire time also includes both codecs,
			// the host scheduler, local TCP, database access and proof production.
			time.Sleep(delay)
			if _, err := writeFrame(server, reply); err != nil {
				return
			}
		}
	}()
	return c, nil
}

const maxFrame = 64 << 20

func writeFrame(w io.Writer, msg any) (int, error) {
	buf, err := rlp.EncodeToBytes(msg)
	if err != nil {
		return 0, err
	}
	if len(buf) > maxFrame {
		return 0, errors.New("archive RPC frame too large")
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(buf)))
	n, err := w.Write(append(frame, buf...))
	if n != len(buf)+4 && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}
func readFrame(r io.Reader, msg any) (int, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, err
	}
	size := binary.BigEndian.Uint32(h[:])
	if size == 0 || size > maxFrame {
		return 0, errors.New("invalid archive RPC frame size")
	}
	data := make([]byte, size)
	n, err := io.ReadFull(r, data)
	if err != nil {
		return 4 + n, err
	}
	return 4 + n, rlp.DecodeBytes(data, msg)
}
func (c *archiveRPC) close() {
	c.conn.Close()
	<-c.done
}
func (c *archiveRPC) fetch(qs []mpt.ArchiveQuery) ([]mpt.ArchiveProof, error) {
	if len(qs) == 0 {
		return nil, nil
	}
	start := time.Now()
	if err := c.conn.SetDeadline(start.Add(c.timeout)); err != nil {
		return nil, err
	}
	sent, err := writeFrame(c.conn, qs)
	if err != nil {
		return nil, err
	}
	var reply rpcReply
	got, err := readFrame(c.conn, &reply)
	if err != nil {
		return nil, err
	}
	if reply.Error != "" {
		return nil, fmt.Errorf("archive: %s", reply.Error)
	}
	if len(reply.Proofs) != len(qs) {
		return nil, errors.New("incomplete archive RPC")
	}
	c.calls++
	c.sent += sent
	c.received += got
	c.durations = append(c.durations, time.Since(start).Nanoseconds())
	return reply.Proofs, nil
}
func (c *archiveRPC) one(q mpt.ArchiveQuery) (mpt.ArchiveProof, error) {
	p, err := c.fetch([]mpt.ArchiveQuery{q})
	if err != nil {
		return mpt.ArchiveProof{}, err
	}
	return p[0], nil
}

type unavailableArchive struct{}

func (unavailableArchive) Get([]byte) ([]byte, error) { return nil, errors.New("version unavailable") }

func TestArchiveRPCFailure(t *testing.T) {
	c, err := startArchiveRPC(unavailableArchive{}, 0)
	checkExperiment(t, err)
	defer c.close()
	if _, err := c.one(mpt.ArchiveQuery{}); err == nil {
		t.Fatal("unknown version accepted")
	}
	slow, err := startArchiveRPC(unavailableArchive{}, 50*time.Millisecond)
	checkExperiment(t, err)
	defer slow.close()
	slow.timeout = 5 * time.Millisecond
	_, err = slow.one(mpt.ArchiveQuery{})
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("expected TCP timeout, got %v", err)
	}
}
