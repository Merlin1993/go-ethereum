package archive

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	trieutils "github.com/ethereum/go-ethereum/trie/utils"
)

var (
	traceStressInputFormat         = flag.String("traceStressInputFormat", "csv", `Trace input format: "csv" or "xatu-parquet"`)
	traceStressParquetAdapter      = flag.String("traceStressParquetAdapter", "", "Path to xatu_parquet_stream.py (required for xatu-parquet input)")
	traceStressParquetReadsDir     = flag.String("traceStressParquetReadsDir", "", "Optional directory containing projected Xatu storage_reads shards")
	traceStressParquetPython       = flag.String("traceStressParquetPython", "python3", "Python interpreter used by the Xatu Parquet adapter")
	traceStressParquetChunkSize    = flag.Uint64("traceStressParquetChunkSize", 1000, "Blocks covered by one Xatu Parquet shard")
	traceStressParquetWait         = flag.Bool("traceStressParquetWait", false, "Wait for not-yet-downloaded Xatu Parquet shards")
	traceStressParquetRequireReady = flag.Bool("traceStressParquetRequireReady", false, "Require a .ready marker beside each Parquet shard")
	traceStressParquetWaitTimeout  = flag.Duration("traceStressParquetWaitTimeout", 0, "Maximum wait per Parquet shard; zero waits indefinitely")
)

const (
	xatuParquetLegacyMagic       = "XATUPQ01"
	xatuParquetCombinedMagic     = "XATUOP01"
	xatuParquetLegacyFrameSize   = 8 + common.AddressLength + common.HashLength + common.HashLength
	xatuParquetCombinedFrameSize = 1 + xatuParquetLegacyFrameSize
)

var xatuParquetZeroValue [common.HashLength]byte

type xatuParquetTraceReader struct {
	stream   io.ReadCloser
	command  *exec.Cmd
	pending  *traceStressOp
	waited   bool
	waitErr  error
	combined bool
}

func newTraceStressWorkloadReader(inputDir string, startFile, fileLimit int) (traceStressOpReader, error) {
	switch *traceStressInputFormat {
	case "csv":
		return newTraceStressReader(inputDir, startFile, fileLimit)
	case "xatu-parquet":
		if startFile != 0 || fileLimit != 0 {
			return nil, errors.New("traceStressStartFile/traceStressFileLimit are not supported with xatu-parquet input")
		}
		if *traceStressParquetAdapter == "" {
			return nil, errors.New("-traceStressParquetAdapter is required with xatu-parquet input")
		}
		if *traceStressParquetChunkSize == 0 {
			return nil, errors.New("traceStressParquetChunkSize must be positive")
		}
		var endBlock uint64
		switch {
		case *traceStressEndBlock > 0:
			endBlock = *traceStressEndBlock
		case *traceStressBlocks > 0:
			endBlock = *traceStressStartBlock + *traceStressBlocks - 1
		default:
			return nil, errors.New("xatu-parquet input requires traceStressEndBlock or traceStressBlocks")
		}
		args := []string{
			*traceStressParquetAdapter,
			"--input-dir", inputDir,
			"--start-block", strconv.FormatUint(*traceStressStartBlock, 10),
			"--end-block", strconv.FormatUint(endBlock, 10),
			"--chunk-size", strconv.FormatUint(*traceStressParquetChunkSize, 10),
		}
		if *traceStressParquetReadsDir != "" {
			args = append(args, "--reads-dir", *traceStressParquetReadsDir)
		}
		if *traceStressParquetWait {
			args = append(args, "--wait")
		}
		if *traceStressParquetRequireReady {
			args = append(args, "--require-ready")
		}
		if *traceStressParquetWaitTimeout > 0 {
			args = append(args, "--wait-timeout", strconv.FormatFloat(traceStressParquetWaitTimeout.Seconds(), 'f', 3, 64))
		}
		cmd := exec.Command(*traceStressParquetPython, args...)
		cmd.Stderr = os.Stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		reader, err := newXatuParquetProtocolReader(stdout)
		if err != nil {
			_ = stdout.Close()
			waitErr := cmd.Wait()
			if waitErr != nil {
				return nil, fmt.Errorf("start Xatu Parquet adapter: %w (adapter: %v)", err, waitErr)
			}
			return nil, err
		}
		reader.command = cmd
		return reader, nil
	default:
		return nil, fmt.Errorf("unsupported traceStressInputFormat %q", *traceStressInputFormat)
	}
}

func newXatuParquetProtocolReader(stream io.ReadCloser) (*xatuParquetTraceReader, error) {
	buffered := bufio.NewReaderSize(stream, 1<<20)
	magic := make([]byte, len(xatuParquetLegacyMagic))
	if _, err := io.ReadFull(buffered, magic); err != nil {
		return nil, fmt.Errorf("read Xatu Parquet stream header: %w", err)
	}
	combined := string(magic) == xatuParquetCombinedMagic
	if string(magic) != xatuParquetLegacyMagic && !combined {
		return nil, fmt.Errorf("invalid Xatu Parquet stream header %q", magic)
	}
	return &xatuParquetTraceReader{
		stream:   &bufferedReadCloser{Reader: buffered, Closer: stream},
		combined: combined,
	}, nil
}

type bufferedReadCloser struct {
	*bufio.Reader
	io.Closer
}

func (r *xatuParquetTraceReader) wait() error {
	if r.waited || r.command == nil {
		return r.waitErr
	}
	r.waited = true
	r.waitErr = r.command.Wait()
	return r.waitErr
}

func (r *xatuParquetTraceReader) Read() (traceStressOp, error) {
	if r.pending != nil {
		op := *r.pending
		r.pending = nil
		return op, nil
	}
	frameSize := xatuParquetLegacyFrameSize
	if r.combined {
		frameSize = xatuParquetCombinedFrameSize
	}
	frame := make([]byte, frameSize)
	_, err := io.ReadFull(r.stream, frame)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if waitErr := r.wait(); waitErr != nil {
				return traceStressOp{}, fmt.Errorf("Xatu Parquet adapter failed: %w", waitErr)
			}
			return traceStressOp{}, io.EOF
		}
		return traceStressOp{}, fmt.Errorf("read Xatu Parquet frame: %w", err)
	}
	offset := 0
	operationKind := byte(0xff)
	if r.combined {
		operationKind = frame[0]
		offset = 1
	}
	block := binary.BigEndian.Uint64(frame[offset : offset+8])
	address := common.BytesToAddress(frame[offset+8 : offset+8+common.AddressLength])
	slotOffset := offset + 8 + common.AddressLength
	slot := frame[slotOffset : slotOffset+common.HashLength]
	valueRaw := frame[slotOffset+common.HashLength:]
	key := trieutils.BinaryTreeStorageSlotKey(address, slot)
	if r.combined {
		switch operationKind {
		case 0:
			return traceStressOp{key: key, kind: traceStressGet, operation: "read", block: block}, nil
		case 1:
			return traceStressOp{key: key, value: crypto.Keccak256(valueRaw), kind: traceStressPut, operation: "write", block: block}, nil
		case 2:
			return traceStressOp{key: key, kind: traceStressDelete, operation: "write", block: block}, nil
		default:
			return traceStressOp{}, fmt.Errorf("invalid Xatu Parquet operation kind %d", operationKind)
		}
	}
	read := traceStressOp{key: key, kind: traceStressGet, operation: "read", block: block}
	write := traceStressOp{key: key, kind: traceStressPut, operation: "write", block: block}
	if bytes.Equal(valueRaw, xatuParquetZeroValue[:]) {
		write.kind = traceStressDelete
	} else {
		write.value = crypto.Keccak256(valueRaw)
	}
	r.pending = &write
	return read, nil
}

func (r *xatuParquetTraceReader) Close() error {
	var errs []error
	if r.stream != nil {
		if err := r.stream.Close(); err != nil {
			errs = append(errs, err)
		}
		r.stream = nil
	}
	if r.command != nil && !r.waited {
		if r.command.Process != nil {
			_ = r.command.Process.Kill()
		}
		if err := r.wait(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func TestXatuParquetProtocolReader(t *testing.T) {
	var stream bytes.Buffer
	stream.WriteString(xatuParquetLegacyMagic)
	writeFrame := func(block uint64, address common.Address, slot, value common.Hash) {
		frame := make([]byte, xatuParquetLegacyFrameSize)
		binary.BigEndian.PutUint64(frame[:8], block)
		copy(frame[8:], address[:])
		copy(frame[8+common.AddressLength:], slot[:])
		copy(frame[8+common.AddressLength+common.HashLength:], value[:])
		stream.Write(frame)
	}
	address := common.HexToAddress("0x1234")
	writeFrame(7, address, common.HexToHash("0x01"), common.HexToHash("0x02"))
	writeFrame(8, address, common.HexToHash("0x03"), common.Hash{})
	reader, err := newXatuParquetProtocolReader(io.NopCloser(bytes.NewReader(stream.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	wants := []struct {
		block uint64
		kind  traceStressKind
		op    string
	}{{7, traceStressGet, "read"}, {7, traceStressPut, "write"}, {8, traceStressGet, "read"}, {8, traceStressDelete, "write"}}
	for i, want := range wants {
		op, err := reader.Read()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if op.block != want.block || op.kind != want.kind || op.operation != want.op {
			t.Fatalf("read %d: block=%d kind=%d op=%q, want %+v", i, op.block, op.kind, op.operation, want)
		}
		if len(op.key) != common.HashLength {
			t.Fatalf("read %d key length %d", i, len(op.key))
		}
	}
	if _, err := reader.Read(); !errors.Is(err, io.EOF) {
		t.Fatalf("final error %v, want EOF", err)
	}
}

func TestXatuParquetCombinedProtocolReader(t *testing.T) {
	var stream bytes.Buffer
	stream.WriteString(xatuParquetCombinedMagic)
	writeFrame := func(kind byte, block uint64, address common.Address, slot, value common.Hash) {
		frame := make([]byte, xatuParquetCombinedFrameSize)
		frame[0] = kind
		binary.BigEndian.PutUint64(frame[1:9], block)
		copy(frame[9:], address[:])
		copy(frame[9+common.AddressLength:], slot[:])
		copy(frame[9+common.AddressLength+common.HashLength:], value[:])
		stream.Write(frame)
	}
	address := common.HexToAddress("0x1234")
	writeFrame(0, 9, address, common.HexToHash("0x01"), common.Hash{})
	writeFrame(1, 9, address, common.HexToHash("0x01"), common.HexToHash("0x02"))
	writeFrame(2, 10, address, common.HexToHash("0x03"), common.Hash{})
	reader, err := newXatuParquetProtocolReader(io.NopCloser(bytes.NewReader(stream.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	wants := []struct {
		block uint64
		kind  traceStressKind
	}{{9, traceStressGet}, {9, traceStressPut}, {10, traceStressDelete}}
	for i, want := range wants {
		op, err := reader.Read()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if op.block != want.block || op.kind != want.kind {
			t.Fatalf("read %d: block=%d kind=%d, want %+v", i, op.block, op.kind, want)
		}
	}
	if _, err := reader.Read(); !errors.Is(err, io.EOF) {
		t.Fatalf("final error %v, want EOF", err)
	}
}
