package msgbus

const minRing = 16

// ring is an unbounded FIFO backed by a growable circular buffer. It shrinks
// again when mostly empty, and zeroes released slots so payloads can be
// garbage collected. base is the sequence number of the oldest element and
// advances on every pop/drop, which lets the broadcast log address messages
// by absolute position. Not safe for concurrent use.
type ring[T any] struct {
	buf  []T
	head int
	n    int
	base uint64
}

// end returns the sequence number the next pushed element will receive.
func (r *ring[T]) end() uint64 { return r.base + uint64(r.n) }

func (r *ring[T]) idx(i int) int {
	j := r.head + i
	if j >= len(r.buf) {
		j -= len(r.buf)
	}
	return j
}

func (r *ring[T]) push(v T) {
	if r.n == len(r.buf) {
		r.resize(max(minRing, 2*len(r.buf)))
	}
	r.buf[r.idx(r.n)] = v
	r.n++
}

// at returns the element with absolute sequence number seq, base <= seq < end.
func (r *ring[T]) at(seq uint64) T { return r.buf[r.idx(int(seq-r.base))] }

func (r *ring[T]) pop() T {
	var zero T
	v := r.buf[r.head]
	r.buf[r.head] = zero
	r.head = r.idx(1)
	r.n--
	r.base++
	r.shrink()
	return v
}

// drop discards the k oldest elements.
func (r *ring[T]) drop(k int) {
	var zero T
	for i := 0; i < k; i++ {
		r.buf[r.idx(i)] = zero
	}
	r.head = r.idx(k)
	r.n -= k
	r.base += uint64(k)
	r.shrink()
}

func (r *ring[T]) shrink() {
	c := len(r.buf)
	nc := c
	for nc > minRing && r.n <= nc/4 {
		nc /= 2
	}
	if nc != c {
		r.resize(nc)
	}
}

func (r *ring[T]) resize(c int) {
	nb := make([]T, c)
	for i := 0; i < r.n; i++ {
		nb[i] = r.buf[r.idx(i)]
	}
	r.buf = nb
	r.head = 0
}
