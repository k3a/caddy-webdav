// Copyright 2015 Matthew Holt
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package webdav

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/net/webdav"
)

// tempFilePrefix is the name prefix of temporary files created while an
// atomic upload is in progress. Such files are hidden from directory
// listings served by this handler.
const tempFilePrefix = ".caddy-upload-"

// maxTempBaseLen limits how much of the target file name is embedded in the
// temporary file name, to stay below common file name length limits.
const maxTempBaseLen = 128

// uploadState tracks whether the request body of a PUT request was read
// completely. It is passed from ServeHTTP to atomicFS via the request context.
type uploadState struct {
	mu  sync.Mutex
	err error
}

func (s *uploadState) setErr(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *uploadState) getErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

type uploadStateKey struct{}

func withUploadState(ctx context.Context, s *uploadState) context.Context {
	return context.WithValue(ctx, uploadStateKey{}, s)
}

func uploadStateFrom(ctx context.Context) *uploadState {
	s, _ := ctx.Value(uploadStateKey{}).(*uploadState)
	return s
}

// trackingBody wraps a request body and records any read error other than
// io.EOF (e.g. client disconnect, short body) in the upload state.
type trackingBody struct {
	io.ReadCloser
	state *uploadState
}

func (b trackingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.state.setErr(err)
	}
	return n, err
}

// atomicFS is a webdav.FileSystem backed by a directory on disk which writes
// uploaded files to a temporary file in the target directory first and
// atomically renames it over the target once the upload completed
// successfully. Failed uploads leave the original file untouched.
//
// Only OpenFile calls carrying an uploadState in their context (i.e. PUT
// requests) are handled atomically; everything else is delegated to
// webdav.Dir.
type atomicFS struct {
	webdav.Dir
}

// resolve mirrors webdav.Dir's unexported path resolution.
func (fs atomicFS) resolve(name string) string {
	if filepath.Separator != '/' && strings.ContainsRune(name, filepath.Separator) ||
		strings.Contains(name, "\x00") {
		return ""
	}
	dir := string(fs.Dir)
	if dir == "" {
		dir = "."
	}
	if name == "" || name[0] != '/' {
		name = "/" + name
	}
	return filepath.Join(dir, filepath.FromSlash(path.Clean(name)))
}

func (fs atomicFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	state := uploadStateFrom(ctx)
	if state == nil || flag&os.O_CREATE == 0 || flag&os.O_TRUNC == 0 || flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		f, err := fs.Dir.OpenFile(ctx, name, flag, perm)
		if err != nil {
			return nil, err
		}
		return hidingFile{f}, nil
	}

	target := fs.resolve(name)
	if target == "" {
		return nil, os.ErrNotExist
	}

	// Keep the permissions of an existing file, like an in-place
	// truncate would. Refuse to replace directories.
	keepMode := false
	if fi, err := os.Stat(target); err == nil {
		if fi.IsDir() {
			return nil, &os.PathError{Op: "open", Path: target, Err: syscall.EISDIR}
		}
		perm = fi.Mode().Perm()
		keepMode = true
	}

	tmp, err := createTemp(filepath.Dir(target), filepath.Base(target), perm)
	if err != nil {
		return nil, err
	}
	if keepMode {
		// os.OpenFile applied the umask; restore the exact original mode.
		if err := tmp.Chmod(perm); err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
			return nil, err
		}
	}
	return &atomicFile{tmp: tmp, target: target, state: state}, nil
}

// createTemp creates a new temporary file in dir. Unlike os.CreateTemp it
// creates the file with the given permissions (subject to the umask), so the
// result matches a file created directly by os.OpenFile.
func createTemp(dir, base string, perm os.FileMode) (*os.File, error) {
	if len(base) > maxTempBaseLen {
		base = base[:maxTempBaseLen]
	}
	for i := 0; i < 10000; i++ {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return nil, err
		}
		name := filepath.Join(dir, tempFilePrefix+hex.EncodeToString(rnd[:])+"-"+base)
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return f, err
	}
	return nil, &os.PathError{Op: "createtemp", Path: dir, Err: os.ErrExist}
}

// atomicFile is a webdav.File writing to a temporary file which replaces the
// target file on Close, unless writing or reading the request body failed.
//
// It deliberately does not embed *os.File, so io.Copy goes through Write
// (and not os.File.ReadFrom) and write errors are observed.
type atomicFile struct {
	tmp    *os.File
	target string
	state  *uploadState

	mu       sync.Mutex
	writeErr error
	closed   bool
}

func (f *atomicFile) Write(p []byte) (int, error) {
	n, err := f.tmp.Write(p)
	if err != nil {
		f.mu.Lock()
		if f.writeErr == nil {
			f.writeErr = err
		}
		f.mu.Unlock()
	}
	return n, err
}

func (f *atomicFile) Read(p []byte) (int, error)                   { return f.tmp.Read(p) }
func (f *atomicFile) Seek(offset int64, whence int) (int64, error) { return f.tmp.Seek(offset, whence) }
func (f *atomicFile) Stat() (os.FileInfo, error)                   { return f.tmp.Stat() }
func (f *atomicFile) Readdir(count int) ([]os.FileInfo, error) {
	return nil, &os.PathError{Op: "readdir", Path: f.target, Err: syscall.ENOTDIR}
}

// Close commits the upload by renaming the temporary file over the target,
// or discards it if the upload failed.
func (f *atomicFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	f.closed = true

	tmpName := f.tmp.Name()
	failErr := f.writeErr
	if failErr == nil {
		failErr = f.state.getErr()
	}
	if failErr != nil {
		f.tmp.Close()
		os.Remove(tmpName)
		return nil // the original error is reported by the caller
	}

	if err := f.tmp.Sync(); err != nil {
		f.tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := f.tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, f.target); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// hidingFile wraps a webdav.File and hides in-progress upload temp files
// from directory listings.
type hidingFile struct {
	webdav.File
}

func (f hidingFile) Readdir(count int) ([]os.FileInfo, error) {
	for {
		infos, err := f.File.Readdir(count)
		filtered := infos[:0]
		for _, fi := range infos {
			if !strings.HasPrefix(fi.Name(), tempFilePrefix) {
				filtered = append(filtered, fi)
			}
		}
		// With count > 0, an empty result with a nil error would be
		// ambiguous, so keep reading if everything was filtered out.
		if count > 0 && len(filtered) == 0 && len(infos) > 0 && err == nil {
			continue
		}
		return filtered, err
	}
}
