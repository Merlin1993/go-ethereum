package jointreplay

import (
	"bytes"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestCompactAccounts(t *testing.T) {
	for _, mask := range []byte{1, 2, 3} {
		raw := [41]byte{mask}
		v, err := CompactRLP.EncodeAccount(raw)
		if err != nil || !bytes.Equal(v, []byte{0xc3, mask, 0x80, 0x80}) {
			t.Fatalf("zero account %x: %x %v", mask, v, err)
		}
		if mask&1 != 0 {
			copy(raw[1:33], bytes.Repeat([]byte{0xff}, 32))
		}
		if mask&2 != 0 {
			copy(raw[33:], bytes.Repeat([]byte{0xff}, 8))
		}
		v, err = CompactRLP.EncodeAccount(raw)
		if err != nil || (mask == 3 && len(v) != 44) {
			t.Fatal(v, err)
		}
		got, err := DecodeCompact(v)
		if err != nil || !bytes.Equal(got, raw[:]) {
			t.Fatal(got, err)
		}
	}
	for _, raw := range [][41]byte{{}, {4}, {1, 40: 2}, {2, 32: 3}} {
		if _, err := CompactRLP.EncodeAccount(raw); err == nil {
			t.Fatalf("invalid account accepted: %x", raw)
		}
	}
}

func TestCompactSlotEncoding(t *testing.T) {
	for _, tc := range []struct{ raw, want []byte }{
		{[]byte{1}, []byte{1}},
		{[]byte{127}, []byte{127}},
		{[]byte{128}, []byte{0x81, 0x80}},
		{[]byte{1, 0}, []byte{0x82, 1, 0}},
		{bytes.Repeat([]byte{0xff}, 32), append([]byte{0xa0}, bytes.Repeat([]byte{0xff}, 32)...)},
	} {
		raw := common.LeftPadBytes(tc.raw, 32)
		v, err := CompactRLP.EncodeSlot(raw)
		if err != nil || !bytes.Equal(v, tc.want) {
			t.Fatal(raw, v, err)
		}
		got, err := DecodeCompact(v)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatal(v, got, err)
		}
	}
	for _, raw := range [][]byte{nil, {1}, make([]byte, 32), make([]byte, 33)} {
		if _, err := CompactRLP.EncodeSlot(raw); err == nil {
			t.Fatal(raw)
		}
	}
}

func TestCompactRejectMalformedValues(t *testing.T) {
	for _, v := range [][]byte{
		nil, {0}, {0x80}, {0x81, 1}, {0x82, 0, 1}, {1, 2},
		append([]byte{0xa1}, bytes.Repeat([]byte{1}, 33)...),
		{0xc0}, {0xc3, 4, 1, 1}, {0xc3, 3, 0, 1}, {0xc3, 2, 1, 1},
		{0xc3, 1, 1, 1}, {0xc3, 3, 1, 0x80, 1},
	} {
		if _, err := DecodeCompact(v); err == nil {
			t.Fatalf("accepted %x", v)
		}
	}
}

func TestProjectedWriteAndDigest(t *testing.T) {
	var projected string
	for _, enc := range []ValueEncoding{CompactRLP, DigestOnly} {
		run := Run{ValueEncoding: enc}
		a, err := run.OpenReplayAccounts(t.TempDir(), "", "", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
		})
		var addr common.Address
		var balance, nonce [40]byte
		balance[31], nonce[39] = 80, 7
		if _, err := a.WriteValue(0, 1, addr, 2, nonce[:]); err != nil {
			t.Fatal(err)
		}
		acc, err := a.WriteValue(0, 2, addr, 1, balance[:])
		if err != nil {
			t.Fatal(err)
		}
		slot, err := a.WriteValue(0, 2, addr, 5, balance[:])
		if err != nil {
			t.Fatal(err)
		}
		if enc == CompactRLP && (!bytes.Equal(acc, []byte{0xc3, 3, 80, 7}) || !bytes.Equal(slot, []byte{80})) {
			t.Fatalf("partial write: %x %x", acc, slot)
		}
		if enc == DigestOnly && !bytes.Equal(slot, crypto.Keccak256(balance[:32])) {
			t.Fatal("legacy slot changed")
		}
		n, sum, err := enc.Scan(func(fn func([]byte, []byte) bool) {
			if fn(make([]byte, 32), acc) {
				fn(bytes.Repeat([]byte{1}, 32), slot)
			}
		})
		if err != nil || n != 2 || (projected != "" && sum != projected) {
			t.Fatal(n, sum, err)
		}
		projected = sum
		if _, _, err = enc.Scan(func(fn func([]byte, []byte) bool) {
			fn(make([]byte, 32), acc)
			fn(make([]byte, 32), slot)
		}); err == nil {
			t.Fatal("duplicate key accepted")
		}
	}
}
