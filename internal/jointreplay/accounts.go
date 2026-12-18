package jointreplay

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/ethereum/go-ethereum/common"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
)

const (
	recordSize    = common.AddressLength + 41
	pageSize      = 128 * recordSize
	batchAccounts = 16384
)

// Accounts materializes partial Xatu writes before trie timing. A single input
// decoder owns it for an entire segment, including transitions between frames.
// The previous checkpoint is immutable. Only this segment's updates spill to
// LevelDB; accounts.bin is the sole durable account state.
type Accounts struct {
	base      *os.File
	baseBytes int64
	baseHash  string
	first     []common.Address // first address of each page, 20 bytes per 128 accounts
	page      [pageSize]byte
	pending   map[common.Address][41]byte
	delta     *leveldb.DB
	scratch   string
}

// OpenAccounts validates the previous account stream before any tree is copied.
func OpenAccounts(work, resume, want string) (*Accounts, error) {
	a := &Accounts{pending: make(map[common.Address][41]byte), baseHash: want}
	if resume != "" {
		f, err := os.Open(filepath.Join(resume, "accounts.bin"))
		if err != nil {
			return nil, err
		}
		a.base = f
		if err = a.index(); err != nil {
			f.Close()
			return nil, err
		}
	}
	var err error
	a.scratch, err = os.MkdirTemp(work, ".accounts-")
	if err == nil {
		a.delta, err = leveldb.OpenFile(a.scratch, &opt.Options{
			BlockCacheCapacity: 64 << 20, WriteBuffer: 16 << 20, OpenFilesCacheCapacity: 64,
			Filter: filter.NewBloomFilter(10),
		})
	}
	if err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *Accounts) Close() error {
	var err error
	if a.base != nil {
		err = a.base.Close()
	}
	if a.delta != nil {
		err = errors.Join(err, a.delta.Close())
	}
	if a.scratch != "" {
		err = errors.Join(err, os.RemoveAll(a.scratch))
	}
	return err
}

func (a *Accounts) index() error {
	info, err := a.base.Stat()
	if err != nil {
		return err
	}
	a.baseBytes = info.Size()
	if a.baseBytes%recordSize != 0 {
		return fmt.Errorf("truncated accounts.bin (%d bytes)", a.baseBytes)
	}
	a.first = make([]common.Address, 0, (a.baseBytes+pageSize-1)/pageSize)
	h := sha256.New()
	r := bufio.NewReaderSize(io.TeeReader(a.base, h), 1<<20)
	var prev common.Address
	var rec [recordSize]byte
	for off := int64(0); off < a.baseBytes; off += recordSize {
		if _, err = io.ReadFull(r, rec[:]); err != nil {
			return err
		}
		addr := common.Address(rec[:20])
		if off > 0 && bytes.Compare(prev[:], addr[:]) >= 0 {
			return fmt.Errorf("unordered accounts.bin at byte %d", off)
		}
		if off%pageSize == 0 {
			a.first = append(a.first, addr)
		}
		prev = addr
	}
	if fmt.Sprintf("%x", h.Sum(nil)) != a.baseHash {
		return errors.New("account state hash mismatch")
	}
	return nil
}

func (a *Accounts) lookup(addr common.Address) ([41]byte, error) {
	if v, ok := a.pending[addr]; ok {
		return v, nil
	}
	v, err := a.delta.Get(addr[:], nil)
	if err == nil {
		if len(v) != 41 {
			return [41]byte{}, errors.New("invalid account delta")
		}
		return [41]byte(v), nil
	}
	if !errors.Is(err, leveldb.ErrNotFound) {
		return [41]byte{}, err
	}
	i := sort.Search(len(a.first), func(i int) bool { return bytes.Compare(a.first[i][:], addr[:]) > 0 }) - 1
	if i < 0 {
		return [41]byte{}, nil
	}
	off := int64(i) * pageSize
	page := a.page[:min(pageSize, a.baseBytes-off)]
	if _, err = a.base.ReadAt(page, off); err != nil {
		return [41]byte{}, err
	}
	n := len(page) / recordSize
	row := func(j int) []byte { return page[j*recordSize : (j+1)*recordSize] }
	j := sort.Search(n, func(j int) bool { return bytes.Compare(row(j)[:20], addr[:]) >= 0 })
	if j < n && bytes.Equal(row(j)[:20], addr[:]) {
		return [41]byte(row(j)[20:]), nil
	}
	return [41]byte{}, nil
}

// Update preserves known zero fields. A full replacement needs no lookup.
func (a *Accounts) Update(addr common.Address, mask byte, fields []byte) ([41]byte, error) {
	var acc [41]byte
	if mask < 1 || mask > 3 || len(fields) != 40 {
		return acc, errors.New("invalid Xatu account write")
	}
	if mask != 3 {
		var err error
		if acc, err = a.lookup(addr); err != nil {
			return acc, err
		}
	}
	acc[0] |= mask
	if mask&1 != 0 {
		copy(acc[1:33], fields[:32])
	}
	if mask&2 != 0 {
		copy(acc[33:], fields[32:])
	}
	a.pending[addr] = acc
	if len(a.pending) >= batchAccounts {
		return acc, a.flush()
	}
	return acc, nil
}

func (a *Accounts) flush() error {
	if len(a.pending) == 0 {
		return nil
	}
	var b leveldb.Batch
	for k, v := range a.pending {
		b.Put(k[:], v[:])
	}
	if err := a.delta.Write(&b, nil); err != nil {
		return err
	}
	clear(a.pending)
	return nil
}

// Save merges two sorted streams. Equal keys always take the segment's
// value. Never truncate the prior checkpoint or allocate a full key list.
func (a *Accounts) Save(work string) (string, error) {
	if err := a.flush(); err != nil {
		return "", err
	}
	f, err := os.OpenFile(filepath.Join(work, "accounts.bin"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	w := bufio.NewWriterSize(io.MultiWriter(f, h), 1<<20)
	if err = a.merge(w); err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func (a *Accounts) merge(w io.Writer) error {
	it := a.delta.NewIterator(nil, &opt.ReadOptions{DontFillCache: true})
	defer it.Release()
	ok := it.First()
	writeDelta := func() error {
		if _, err := w.Write(it.Key()); err != nil {
			return err
		}
		if _, err := w.Write(it.Value()); err != nil {
			return err
		}
		ok = it.Next()
		return nil
	}
	if a.base != nil {
		h := sha256.New()
		r := bufio.NewReaderSize(io.TeeReader(io.NewSectionReader(a.base, 0, a.baseBytes), h), 1<<20)
		var rec [recordSize]byte
		for off := int64(0); off < a.baseBytes; off += recordSize {
			if _, err := io.ReadFull(r, rec[:]); err != nil {
				return err
			}
			for ok && bytes.Compare(it.Key(), rec[:20]) < 0 {
				if err := writeDelta(); err != nil {
					return err
				}
			}
			if ok && bytes.Equal(it.Key(), rec[:20]) {
				continue
			}
			if _, err := w.Write(rec[:]); err != nil {
				return err
			}
		}
		if fmt.Sprintf("%x", h.Sum(nil)) != a.baseHash {
			return errors.New("account checkpoint changed during replay")
		}
	}
	for ok {
		if err := writeDelta(); err != nil {
			return err
		}
	}
	return it.Error()
}
