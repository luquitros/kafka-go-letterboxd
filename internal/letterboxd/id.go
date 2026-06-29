package letterboxd

import "sync/atomic"

// counter garante unicidade entre eventos gerados no mesmo nanossegundo.
var counter atomic.Uint64
