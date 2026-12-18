package dmt

import "crypto/sha256"

// CoverageProof supplies the leaf order and value digests for recomputing
// an exact routing prefix after deletions. No raw values are needed.
func (a *Archive) CoverageProof() []byte {
	out := make([]byte, 0, len(a.entries)*64)
	for _, e := range a.entries {
		h := sha256.Sum256(e.Value)
		out = append(out, e.Key[:]...)
		out = append(out, h[:]...)
	}
	return out
}

func (b *Bucket) CoverageKeys(proof []byte) (map[string][]byte, error) {
	n := b.Count()
	if n == 0 || len(proof) != n*64 {
		return nil, ErrProof
	}
	keys := make(map[string][]byte, n)
	var f frontier
	for i := 0; i < n; i++ {
		key := Key(proof[:32])
		h := leafDigest(key, Hash(proof[32:64]))
		keys[string(proof[:32])] = nil
		proof = proof[64:]
		level := 0
		for ; i&(1<<level) != 0; level++ {
			h = join(f[level], h)
		}
		f[level] = h
	}
	if len(keys) != n || f.root(n) != b.Root() {
		return nil, ErrProof
	}
	return keys, nil
}
