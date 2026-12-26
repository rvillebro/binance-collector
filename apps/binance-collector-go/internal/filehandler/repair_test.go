package filehandler

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

var testDay = time.Date(2025, 1, 29, 12, 0, 0, 0, time.UTC)

func gzipMember(t *testing.T, data []byte, finished bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	end := zw.Flush
	if finished {
		end = zw.Close
	}
	if err := end(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func testLines(n int) []byte {
	var buf bytes.Buffer
	for i := 0; i < n; i++ {
		fmt.Fprintf(&buf, "{\"n\": %d}\n", i*i)
	}
	return buf.Bytes()
}

func writeRaw(t *testing.T, path string, parts ...[]byte) {
	t.Helper()
	if err := os.WriteFile(path, bytes.Join(parts, nil), 0640); err != nil {
		t.Fatal(err)
	}
}

func readRaw(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func assertOnlyFiles(t *testing.T, dir string, want int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != want {
		t.Errorf("got %d files, want %d: %v", len(entries), want, entries)
	}
}

func TestRepair_LeavesMissingAndIntactFilesAlone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.gz")
	if err := repairUnfinishedGzip(path); err != nil {
		t.Fatalf("missing file: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("missing file was created: %v", err)
	}

	lines := testLines(1000)
	for name, content := range map[string][]byte{
		"empty":       {},
		"one member":  gzipMember(t, lines, true),
		"two members": append(gzipMember(t, lines, true), gzipMember(t, lines, true)...),
	} {
		writeRaw(t, path, content)
		before, _ := os.Stat(path)
		if err := repairUnfinishedGzip(path); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		after, _ := os.Stat(path)
		if !os.SameFile(before, after) || !bytes.Equal(readRaw(t, path), content) {
			t.Errorf("%s: intact file was changed", name)
		}
	}
}

func TestRepair_FinishesTheLastMember(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.gz")
	lines := testLines(100_000) // larger than one read buffer
	writeRaw(t, path, gzipMember(t, []byte("first\n"), true), gzipMember(t, lines, false))
	if err := repairUnfinishedGzip(path); err != nil {
		t.Fatal(err)
	}
	verifyFile(t, path, append([]byte("first\n"), lines...))
	assertOnlyFiles(t, filepath.Dir(path), 1)
	if info, _ := os.Stat(path); info.Mode().Perm() != 0640 {
		t.Errorf("mode = %o, want 640", info.Mode().Perm())
	}
}

func TestRepair_AnyCutKeepsOnlyCompleteLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.gz")
	lines := testLines(1000)
	content := gzipMember(t, lines, true)
	longest := 0
	for cut := 1; cut < len(content); cut += 37 {
		writeRaw(t, path, content[:cut])
		if err := repairUnfinishedGzip(path); err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		var got bytes.Buffer
		if err := decompress(path, &got); err != nil {
			t.Fatalf("cut %d: still unreadable: %v", cut, err)
		}
		if !bytes.HasPrefix(lines, got.Bytes()) || (got.Len() > 0 && got.Bytes()[got.Len()-1] != '\n') {
			t.Fatalf("cut %d: kept something other than complete lines", cut)
		}
		if got.Len() < longest {
			t.Fatalf("cut %d: kept %d bytes, fewer than an earlier cut (%d)", cut, got.Len(), longest)
		}
		longest = got.Len()
	}
	if longest < len(lines)*9/10 {
		t.Errorf("a nearly complete file kept only %d of %d bytes", longest, len(lines))
	}
}

func TestRepair_MovesCorruptFilesAsideWithoutOverwriting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.gz")
	// What appending without a repair used to produce.
	corrupt := append(gzipMember(t, []byte("1\n"), false), gzipMember(t, []byte("2\n"), true)...)
	for range 2 {
		writeRaw(t, path, corrupt)
		if err := repairUnfinishedGzip(path); err != nil {
			t.Fatal(err)
		}
	}
	assertOnlyFiles(t, filepath.Dir(path), 2)
	for _, suffix := range []string{".corrupt", ".corrupt2"} {
		if !bytes.Equal(readRaw(t, path+suffix), corrupt) {
			t.Errorf("%s differs from the original", suffix)
		}
	}
}

func TestRepair_FailureKeepsTheOriginal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.gz")
	content := gzipMember(t, testLines(10), false)
	writeRaw(t, path, content)
	if err := os.Mkdir(path+".repairing", 0755); err != nil { // blocks the repair file
		t.Fatal(err)
	}
	if err := repairUnfinishedGzip(path); err == nil {
		t.Fatal("expected the repair to fail")
	}
	if !bytes.Equal(readRaw(t, path), content) {
		t.Error("the original was changed")
	}
}

func TestCompleteLines_JoinsLinesSplitAcrossWrites(t *testing.T) {
	var got bytes.Buffer
	c := &completeLines{w: &got}
	for _, part := range []string{"a", "b", "c\nd", "e\n", "f"} {
		if _, err := io.WriteString(c, part); err != nil {
			t.Fatal(err)
		}
	}
	if got.String() != "abc\nde\n" || string(c.partial) != "f" {
		t.Errorf("got %q, partial %q", got.String(), c.partial)
	}
}

func newTestHandler(t *testing.T, dir string) *DatetimeFileHandler {
	t.Helper()
	h, err := NewDatetimeFileHandler("test", filepath.Join(dir, "{dt}.gz"), "2006-01-02", "UTC", 0)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// TestHelperWriteAndDie is not a test: it is the process killed by the test below.
func TestHelperWriteAndDie(t *testing.T) {
	dir := os.Getenv("REPAIR_TEST_DIR")
	if dir == "" {
		t.Skip("helper process for TestHandler_AppendsReadablyAfterBeingKilled")
	}
	if _, err := newTestHandler(t, dir).Write(testDay, []byte("before\n")); err != nil {
		t.Fatal(err)
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

func TestHandler_AppendsReadablyAfterBeingKilled(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperWriteAndDie$")
	cmd.Env = append(os.Environ(), "REPAIR_TEST_DIR="+dir)
	out, err := cmd.CombinedOutput()
	status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("helper was not killed: %v\n%s", err, out)
	}

	h := newTestHandler(t, dir)
	if _, err := h.Write(testDay, []byte("after\n")); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	verifyFile(t, filepath.Join(dir, "2025-01-29.gz"), []byte("before\nafter\n"))
}

// A failed write leaves the member unfinished too, without any crash.
func TestHandler_AppendsReadablyAfterAFailedWrite(t *testing.T) {
	dir := t.TempDir()
	h := newTestHandler(t, dir)
	if _, err := h.Write(testDay, []byte("before\n")); err != nil {
		t.Fatal(err)
	}
	_ = h.currentFile.Close() // makes the next write fail
	if _, err := h.Write(testDay, []byte("lost\n")); err == nil {
		t.Fatal("expected the write to fail")
	}
	if _, err := h.Write(testDay, []byte("after\n")); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	verifyFile(t, filepath.Join(dir, "2025-01-29.gz"), []byte("before\nafter\n"))
}
