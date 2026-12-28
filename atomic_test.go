package webdav

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"go.uber.org/zap"
	"golang.org/x/net/webdav"
)

func newTestHandler(t *testing.T, atomic bool) (WebDAV, string) {
	t.Helper()
	root := t.TempDir()
	return WebDAV{
		Root:          root,
		AtomicUploads: atomic,
		lockSystem:    webdav.NewMemLS(),
		logger:        zap.NewNop(),
	}, root
}

func serve(t *testing.T, wd WebDAV, r *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	repl := caddy.NewReplacer()
	r = r.WithContext(context.WithValue(r.Context(), caddy.ReplacerCtxKey, repl))
	w := httptest.NewRecorder()
	if err := wd.ServeHTTP(w, r, nil); err != nil {
		t.Fatalf("ServeHTTP: %v", err)
	}
	return w
}

func listTempFiles(t *testing.T, dir string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, tempFilePrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestAtomicPutReplacesFile(t *testing.T) {
	wd, root := newTestHandler(t, true)
	target := filepath.Join(root, "a.jpg")
	if err := os.WriteFile(target, []byte("old"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0o640); err != nil {
		t.Fatal(err)
	}

	w := serve(t, wd, httptest.NewRequest(http.MethodPut, "/a.jpg", strings.NewReader("new content")))
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", w.Code)
	}
	if w.Header().Get("ETag") == "" {
		t.Error("missing ETag")
	}
	if got := readFile(t, target); got != "new content" {
		t.Errorf("content = %q", got)
	}
	fi, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o640 {
		t.Errorf("mode = %v, want 0640", fi.Mode().Perm())
	}
	if tmp := listTempFiles(t, root); len(tmp) != 0 {
		t.Errorf("leftover temp files: %v", tmp)
	}
}

func TestAtomicPutNewFile(t *testing.T) {
	wd, root := newTestHandler(t, true)
	w := serve(t, wd, httptest.NewRequest(http.MethodPut, "/new.jpg", strings.NewReader("data")))
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", w.Code)
	}
	if got := readFile(t, filepath.Join(root, "new.jpg")); got != "data" {
		t.Errorf("content = %q", got)
	}
}

func TestAtomicPutMissingParent(t *testing.T) {
	wd, _ := newTestHandler(t, true)
	w := serve(t, wd, httptest.NewRequest(http.MethodPut, "/nodir/x.jpg", strings.NewReader("data")))
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", w.Code)
	}
}

func TestAtomicPutOntoDirectory(t *testing.T) {
	wd, root := newTestHandler(t, true)
	if err := os.Mkdir(filepath.Join(root, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	w := serve(t, wd, httptest.NewRequest(http.MethodPut, "/dir", strings.NewReader("data")))
	if w.Code < 400 {
		t.Fatalf("status = %d, want error", w.Code)
	}
	if fi, err := os.Stat(filepath.Join(root, "dir")); err != nil || !fi.IsDir() {
		t.Errorf("directory was replaced")
	}
	if tmp := listTempFiles(t, root); len(tmp) != 0 {
		t.Errorf("leftover temp files: %v", tmp)
	}
}

// failingReader returns some data and then an error, like a client
// connection that dropped mid-upload.
type failingReader struct{ data io.Reader }

func (r *failingReader) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func TestAtomicPutAbortedKeepsOriginal(t *testing.T) {
	wd, root := newTestHandler(t, true)
	target := filepath.Join(root, "a.jpg")
	if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	body := &failingReader{strings.NewReader("partial")}
	w := serve(t, wd, httptest.NewRequest(http.MethodPut, "/a.jpg", body))
	if w.Code < 400 {
		t.Fatalf("status = %d, want error", w.Code)
	}
	if got := readFile(t, target); got != "old" {
		t.Errorf("content = %q, want original", got)
	}
	if tmp := listTempFiles(t, root); len(tmp) != 0 {
		t.Errorf("leftover temp files: %v", tmp)
	}
}

func TestAtomicPutAbortedNewFileNotCreated(t *testing.T) {
	wd, root := newTestHandler(t, true)
	body := &failingReader{strings.NewReader("partial")}
	serve(t, wd, httptest.NewRequest(http.MethodPut, "/a.jpg", body))
	if _, err := os.Stat(filepath.Join(root, "a.jpg")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("target exists after aborted upload (err=%v)", err)
	}
}

func TestNonAtomicPutAbortedLeavesPartial(t *testing.T) {
	// Documents the default behaviour the option exists to fix.
	wd, root := newTestHandler(t, false)
	target := filepath.Join(root, "a.jpg")
	if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	serve(t, wd, httptest.NewRequest(http.MethodPut, "/a.jpg", &failingReader{strings.NewReader("partial")}))
	if got := readFile(t, target); got != "partial" {
		t.Errorf("content = %q, want partial", got)
	}
}

func TestAtomicPutInProgressInvisible(t *testing.T) {
	wd, root := newTestHandler(t, true)
	target := filepath.Join(root, "a.jpg")
	if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	done := make(chan *httptest.ResponseRecorder)
	go func() {
		done <- serve(t, wd, httptest.NewRequest(http.MethodPut, "/a.jpg", pr))
	}()

	if _, err := pw.Write([]byte("first half ")); err != nil {
		t.Fatal(err)
	}
	// The write above returns once the handler consumed it; the data is
	// now in the temp file.
	deadline := time.Now().Add(2 * time.Second)
	for len(listTempFiles(t, root)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(listTempFiles(t, root)) != 1 {
		t.Fatal("expected one temp file during upload")
	}
	if got := readFile(t, target); got != "old" {
		t.Errorf("content during upload = %q, want original", got)
	}

	// Temp files must not appear in PROPFIND listings.
	req := httptest.NewRequest("PROPFIND", "/", nil)
	req.Header.Set("Depth", "1")
	pf := serve(t, wd, req)
	if strings.Contains(pf.Body.String(), tempFilePrefix) {
		t.Errorf("temp file visible in PROPFIND:\n%s", pf.Body.String())
	}
	if !strings.Contains(pf.Body.String(), "a.jpg") {
		t.Errorf("a.jpg missing from PROPFIND:\n%s", pf.Body.String())
	}

	pw.Write([]byte("second half"))
	pw.Close()
	w := <-done
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", w.Code)
	}
	if got := readFile(t, target); got != "first half second half" {
		t.Errorf("content = %q", got)
	}
}
