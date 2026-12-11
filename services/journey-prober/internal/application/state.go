package application

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
)

var ErrState = errors.New("incomplete or unreadable journey runtime history")
var stateMarker = []byte("journey-runtime-state-v1\n")

// A missing database in an initialized runtime is data loss, not an invitation
// to reset its counters. Ambiguous partial first initialization also fails
// closed; it is never repaired by deleting a possibly valuable database.
func checkState(directory string) error {
	if directory == "" {
		return ErrState
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	info, err := os.Stat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0007 != 0 {
		return ErrState
	}
	exists := func(name string) (bool, error) {
		info, err := os.Lstat(filepath.Join(directory, name))
		if os.IsNotExist(err) {
			return false, nil
		}
		if err != nil || !info.Mode().IsRegular() {
			return false, ErrState
		}
		return true, nil
	}
	annual, err := exists("availability.db")
	if err != nil {
		return err
	}
	pending, err := exists("mutations.db")
	if err != nil {
		return err
	}
	if annual != pending {
		return ErrState
	}
	marker, err := os.ReadFile(filepath.Join(directory, "initialized"))
	if err == nil && (!bytes.Equal(marker, stateMarker) || !annual) {
		return ErrState
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
func markState(directory string) error {
	name := filepath.Join(directory, "initialized")
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if os.IsExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err = file.Write(stateMarker); err == nil {
		err = file.Sync()
	}
	closed := file.Close()
	if err == nil {
		err = closed
	}
	if err != nil {
		return err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
