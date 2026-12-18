package jointreplay

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
)

// ValueEncoding is part of the checkpoint identity. A digest-only database
// cannot be upgraded in place, even if its projected state digest matches.
type ValueEncoding string

const (
	CompactRLP ValueEncoding = "compact-rlp-v1"
	DigestOnly ValueEncoding = "keccak256-v1" // fixed-width binary/Verkle drivers
)

type accountValue struct {
	Known   uint8
	Balance []byte
	Nonce   uint64
}

func (a accountValue) valid() bool {
	return a.Known >= 1 && a.Known <= 3 && len(a.Balance) <= 32 &&
		(len(a.Balance) == 0 || (a.Known&1 != 0 && a.Balance[0] != 0)) &&
		(a.Known&2 != 0 || a.Nonce == 0)
}

// EncodeAccount preserves the difference between a known zero and an
// unobserved field. No per-account storage root or code is in this projection.
func (e ValueEncoding) EncodeAccount(raw [41]byte) ([]byte, error) {
	a := accountValue{raw[0], bytes.TrimLeft(raw[1:33], "\x00"), binary.BigEndian.Uint64(raw[33:])}
	if !a.valid() {
		return nil, errors.New("invalid projected account")
	}
	switch e {
	case CompactRLP:
		return rlp.EncodeToBytes(a)
	case DigestOnly:
		return crypto.Keccak256(raw[:]), nil
	default:
		return nil, fmt.Errorf("unknown value encoding %q", e)
	}
}

func (e ValueEncoding) EncodeSlot(raw []byte) ([]byte, error) {
	if len(raw) != 32 {
		return nil, errors.New("invalid slot width")
	}
	v := bytes.TrimLeft(raw, "\x00")
	if len(v) == 0 {
		return nil, errors.New("zero slot must use delete opcode 6")
	}
	switch e {
	case CompactRLP:
		return rlp.EncodeToBytes(v)
	case DigestOnly:
		return crypto.Keccak256(raw), nil
	default:
		return nil, fmt.Errorf("unknown value encoding %q", e)
	}
}

// WriteValue is shared by both LOWDXA01 readers. Reads and deletions bypass it.
func (a *ReplayAccounts) WriteValue(height, tx uint32, addr common.Address, op byte, fields []byte) ([]byte, error) {
	if len(fields) != 40 {
		return nil, errors.New("invalid write field width")
	}
	if op == 5 {
		return a.encoding.EncodeSlot(fields[:32])
	}
	acc, err := a.Update(height, tx, addr, op, fields)
	if err != nil {
		return nil, err
	}
	return a.encoding.EncodeAccount(acc)
}

// DecodeCompact returns the canonical 41-byte account projection or 32-byte
// nonzero slot. Lists and strings distinguish the two without an extra tag.
func DecodeCompact(value []byte) ([]byte, error) {
	if len(value) == 0 {
		return nil, errors.New("empty compact value")
	}
	if value[0] >= 0xc0 {
		var a accountValue
		if err := rlp.DecodeBytes(value, &a); err != nil {
			return nil, err
		}
		if !a.valid() {
			return nil, errors.New("invalid compact account")
		}
		raw := make([]byte, 41)
		raw[0] = a.Known
		copy(raw[33-len(a.Balance):33], a.Balance)
		binary.BigEndian.PutUint64(raw[33:], a.Nonce)
		return raw, nil
	}
	slot, rest, err := rlp.SplitString(value)
	if err != nil || len(rest) != 0 || len(slot) == 0 || len(slot) > 32 || slot[0] == 0 {
		return nil, errors.New("invalid compact slot")
	}
	return common.LeftPadBytes(slot, 32), nil
}

// Scan preserves the historical logical digest for comparisons across layouts.
// Hashing the decoded value happens only on checkpoint scans, never on the
// compact write path. Roots still commit to the actual encoded tree values.
func (e ValueEncoding) Scan(each func(func([]byte, []byte) bool)) (uint64, string, error) {
	h := sha256.New()
	var count uint64
	var last []byte
	var err error
	each(func(k, v []byte) bool {
		if len(k) != 32 || bytes.Compare(k, last) <= 0 {
			err = fmt.Errorf("invalid or unordered key %x", k)
			return false
		}
		switch e {
		case CompactRLP:
			raw, decodeErr := DecodeCompact(v)
			if decodeErr != nil {
				err = fmt.Errorf("key %x: %w", k, decodeErr)
				return false
			}
			v = crypto.Keccak256(raw)
		case DigestOnly:
			if len(v) != 32 {
				err = fmt.Errorf("invalid digest width for key %x", k)
				return false
			}
		default:
			err = fmt.Errorf("unknown value encoding %q", e)
			return false
		}
		last = append(last[:0], k...)
		count++
		h.Write(k)
		h.Write(v)
		return true
	})
	if err != nil {
		return 0, "", err
	}
	return count, fmt.Sprintf("%x", h.Sum(nil)), nil
}
