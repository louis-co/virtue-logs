//go:build !linux && !darwin

package backup

import "errors"

func renameExclusive(fd int, from, to string) error {
	return errors.New("atomic non-replacing publication requires Linux or macOS")
}
