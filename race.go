//go:build unix && race

package torx

import "runtime"

// raceErrors is how many data races the race detector has reported in this
// process so far.
func raceErrors() int { return runtime.RaceErrors() }
