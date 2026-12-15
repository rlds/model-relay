package gateway

import (
	"math/rand"
	"sync"
)

// randWrapper is a mutex-guarded RNG for weighted selection.
type randWrapper struct {
	mu sync.Mutex
	r  *rand.Rand
}

func newRandWrapper(seed int64) *randWrapper {
	return &randWrapper{r: rand.New(rand.NewSource(seed))}
}

func (w *randWrapper) intn(n int) int {
	if n <= 1 {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.r.Intn(n)
}
