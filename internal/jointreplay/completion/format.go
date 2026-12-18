// Package completion describes a read-only supplement to LOWDXA01 account writes.
// It is never a source of answers for state reads.
package completion

import (
	"encoding/binary"
	"fmt"
	"hash"
)

const Format = "xatu-account-fields-v1"

type Index struct {
	Format       string   `json:"format"`
	Manifest     string   `json:"manifest_sha256"`
	Seed         string   `json:"seed_sha256,omitempty"`
	SeedAccounts string   `json:"seed_accounts_sha256,omitempty"`
	Windows      []Window `json:"windows"`
}

type Window struct {
	First  uint64    `json:"first"`
	Last   uint64    `json:"last"`
	Input  string    `json:"framed_input_sha256"`
	Counts [3]uint64 `json:"account_masks"`
	Bytes  int64     `json:"gzip_bytes"`
	SHA    string    `json:"gzip_sha256"`
	Writes string    `json:"writes_sha256"`
}

func (w Window) Name() string        { return fmt.Sprintf("b%d.acct.gz", w.First) }
func (w Window) BitmapBytes() uint64 { return (w.Counts[0] + w.Counts[1] + 7) / 8 }
func (w Window) RawBytes() uint64    { return w.BitmapBytes() + w.Counts[0]*8 + w.Counts[1]*32 }

// WriteDigest binds the order and original field mask, even for identical values.
// Reuse scratch across updates to avoid an allocation per account.
func WriteDigest(h hash.Hash, scratch *[70]byte, height, tx uint32, mask byte, addr [20]byte, acc [41]byte) {
	binary.BigEndian.PutUint32(scratch[:4], height)
	binary.BigEndian.PutUint32(scratch[4:8], tx)
	scratch[8] = mask
	copy(scratch[9:29], addr[:])
	copy(scratch[29:], acc[:])
	h.Write(scratch[:])
}
