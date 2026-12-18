package jointreplay

// Block caches the first lookup (including misses), then the latest value
// or tombstone. Input byte slices are immutable for the life of the block.
type Block struct {
	index   map[[32]byte]int
	entries []change
	writes  []int
	Hits    int64
}

type change struct {
	key   [32]byte
	value []byte
	dirty bool
}

func (b *Block) Lookup(key []byte) ([]byte, bool) {
	i, ok := b.index[[32]byte(key)]
	if !ok {
		return nil, false
	}
	return b.entries[i].value, true
}

func (b *Block) Store(key, value []byte, dirty bool) {
	if b.index == nil {
		b.index = make(map[[32]byte]int)
	}
	k := [32]byte(key)
	i, ok := b.index[k]
	if !ok {
		i = len(b.entries)
		b.index[k] = i
		b.entries = append(b.entries, change{key: k})
	}
	c := &b.entries[i]
	c.value = value
	if dirty && !c.dirty {
		c.dirty = true
		b.writes = append(b.writes, i)
	}
}

func (b *Block) Len() int { return len(b.writes) }
func (b *Block) Flush(apply func([]byte, []byte) error) error {
	for _, i := range b.writes {
		c := &b.entries[i]
		if err := apply(c.key[:], c.value); err != nil {
			return err
		}
	}
	return nil
}
func (b *Block) Reset() {
	clear(b.index)
	clear(b.entries)
	b.entries = b.entries[:0]
	b.writes = b.writes[:0]
	b.Hits = 0
}
