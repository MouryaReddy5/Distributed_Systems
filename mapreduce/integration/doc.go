// Package integration holds end-to-end tests that run a coordinator and
// several workers together and compare the result with the sequential
// reference implementation.
//
// Two styles are used:
//
//   - In-process: coordinator and workers are goroutines in the test binary.
//     This is fast, lets the race detector see both sides, and lets test apps
//     share counters with the test (used to prove tasks run in parallel).
//   - Subprocess: the test binary re-executes itself in a "worker" or
//     "coordinator" role (see TestMain). This is needed whenever a process
//     must really die: the fault-injection app calls os.Exit, which would
//     kill an in-process test, and the early-exit test watches which OS
//     process exits first.
package integration
