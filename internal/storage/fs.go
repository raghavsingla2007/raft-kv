package storage

import (
	"os"
	"path/filepath"
	"slices"
)

// FS is the file system layer under the WAL. The real one is OSFS; tests
// substitute a fault-injecting one (short writes, write errors, fsync
// errors) to check that the WAL treats every such error as fatal.
type FS interface {
	// MkdirAll creates dir and its parents.
	MkdirAll(dir string) error
	// List returns the names of the files in dir, sorted.
	List(dir string) ([]string, error)
	// ReadFile returns the contents of a file.
	ReadFile(path string) ([]byte, error)
	// Create creates a new file for appending; it fails if the file
	// exists.
	Create(path string) (File, error)
	// OpenAppend opens an existing file for appending.
	OpenAppend(path string) (File, error)
	// Truncate cuts a file to size bytes.
	Truncate(path string, size int64) error
	// SyncDir makes the directory entries of dir durable (needed after a
	// file is created, renamed or removed, so that the change survives a
	// power loss).
	SyncDir(dir string) error
	// Rename atomically replaces newPath with oldPath.
	Rename(oldPath, newPath string) error
	// Remove deletes a file.
	Remove(path string) error
}

// File is an open file that is only appended to.
type File interface {
	// Write appends p. A short write returns an error.
	Write(p []byte) (int, error)
	// Sync makes the written data durable (fsync).
	Sync() error
	// Close closes the file.
	Close() error
}

// OSFS is the real file system.
type OSFS struct{}

var _ FS = OSFS{}

// MkdirAll implements FS.
func (OSFS) MkdirAll(dir string) error { return os.MkdirAll(dir, 0o755) }

// List implements FS.
func (OSFS) List(dir string) ([]string, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, de := range des {
		if !de.IsDir() {
			names = append(names, de.Name())
		}
	}
	slices.Sort(names)
	return names, nil
}

// ReadFile implements FS.
func (OSFS) ReadFile(path string) ([]byte, error) { return os.ReadFile(path) }

// Create implements FS.
func (OSFS) Create(path string) (File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o644)
}

// OpenAppend implements FS.
func (OSFS) OpenAppend(path string) (File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
}

// Truncate implements FS.
func (OSFS) Truncate(path string, size int64) error { return os.Truncate(path, size) }

// Rename implements FS.
func (OSFS) Rename(oldPath, newPath string) error { return os.Rename(oldPath, newPath) }

// Remove implements FS.
func (OSFS) Remove(path string) error { return os.Remove(path) }

// SyncDir implements FS. On darwin, File.Sync issues F_FULLFSYNC.
func (OSFS) SyncDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
