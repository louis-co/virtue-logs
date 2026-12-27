//go:build !darwin && !linux

package store

import "os"

func adviseRandom(*os.File)                                  {}
func adviseStream(*os.File)                                  {}
func mapReadOnly(*os.File, int64, int, bool) ([]byte, error) { return nil, os.ErrInvalid }
func unmapWindow([]byte) error                               { return os.ErrInvalid }
func residentPages([]byte) []byte                            { return nil }
