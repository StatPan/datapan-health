//go:build !unix

package productdelivery

import "os"

func lockFileExclusive(_ *os.File) error {
	return nil
}

func lockFileExclusiveWait(_ *os.File) error {
	return nil
}

func unlockFile(_ *os.File) error {
	return nil
}
