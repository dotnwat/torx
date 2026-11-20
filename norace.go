//go:build unix && !race

package torx

// raceErrors is how many data races the race detector has reported in this
// process so far: none, in a process built without it.
func raceErrors() int { return 0 }
