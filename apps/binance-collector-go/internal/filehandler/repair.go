package filehandler

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
)

const repairBufferSize = 256 * 1024

// repairUnfinishedGzip ensures a gzip JSONL file can be appended to. It does nothing
// if the file is missing or intact.
//
// A killed process leaves its last gzip member without an end, and appending another
// member after it makes the file unreadable to standard gzip readers. Such a file is
// rewritten with every complete line that can be read from it, and replaced atomically.
// A file that is corrupt in some other way is renamed to *.corrupt instead, because data
// after the damage may still be recoverable by hand.
//
// No other process may be writing to the file. This reads the whole file.
func repairUnfinishedGzip(path string) error {
	err := decompress(path, io.Discard)
	switch {
	case err == nil || errors.Is(err, os.ErrNotExist):
		return nil
	case errors.Is(err, io.ErrUnexpectedEOF):
		return rewriteCompleteLines(path)
	case isCorrupt(err):
		target, moveErr := moveAside(path)
		if moveErr != nil {
			return fmt.Errorf("moving corrupt file aside: %w", moveErr)
		}
		log.Printf("%s is corrupt (%v); moved it to %s and starting a new file", path, err, target)
		return nil
	default:
		return fmt.Errorf("checking %s: %w", path, err)
	}
}

func isCorrupt(err error) bool {
	var corrupt flate.CorruptInputError
	return errors.Is(err, gzip.ErrHeader) || errors.Is(err, gzip.ErrChecksum) || errors.As(err, &corrupt)
}

// decompress writes everything readable in the gzip file at path to w. It returns
// io.ErrUnexpectedEOF if the last member is unfinished; an empty file is fine.
func decompress(path string, w io.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	zr, err := gzip.NewReader(bufio.NewReaderSize(f, repairBufferSize))
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = io.Copy(w, zr)
	return err
}

func rewriteCompleteLines(path string) (err error) {
	log.Printf("%s was left unfinished, repairing it", path)
	info, err := os.Stat(path)
	if err != nil {
		return err
	}

	tempPath := path + ".repairing"
	temp, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("creating repair file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = temp.Close() // fails harmlessly if already closed
			_ = os.Remove(tempPath)
		}
	}()

	zw := gzip.NewWriter(temp)
	lines := &completeLines{w: zw}
	if err := decompress(path, lines); err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("copying lines of %s: %w", path, err)
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("finishing repair file: %w", err)
	}
	if err := temp.Chmod(info.Mode().Perm()); err != nil {
		return fmt.Errorf("setting repair file mode: %w", err)
	}
	if err := temp.Sync(); err != nil {
		return fmt.Errorf("syncing repair file: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("closing repair file: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("replacing unfinished file: %w", err)
	}
	log.Printf("Repaired %s, dropping %d bytes of an incomplete last line", path, len(lines.partial))
	return nil
}

// completeLines passes on only whole lines, holding back the text after the last newline.
type completeLines struct {
	w       io.Writer
	partial []byte
}

func (c *completeLines) Write(p []byte) (int, error) {
	end := bytes.LastIndexByte(p, '\n') + 1
	if end > 0 {
		if _, err := c.w.Write(c.partial); err != nil {
			return 0, err
		}
		if _, err := c.w.Write(p[:end]); err != nil {
			return 0, err
		}
		c.partial = c.partial[:0]
	}
	c.partial = append(c.partial, p[end:]...)
	return len(p), nil
}

// moveAside renames path to the first free *.corrupt, *.corrupt2, ... name.
func moveAside(path string) (string, error) {
	target := path + ".corrupt"
	for n := 2; ; n++ {
		_, err := os.Lstat(target)
		if errors.Is(err, os.ErrNotExist) {
			return target, os.Rename(path, target)
		}
		if err != nil {
			return "", err
		}
		target = fmt.Sprintf("%s.corrupt%d", path, n)
	}
}
