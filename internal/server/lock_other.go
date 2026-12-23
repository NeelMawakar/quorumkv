//go:build !unix

package server

import "os"

// lockDir is a no-op where flock is unavailable; run one server per directory.
func lockDir(string) (*os.File, error) { return os.Open(os.DevNull) }
