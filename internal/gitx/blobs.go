package gitx

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// EachBlob streams blobs through one git process, in order. visit reads exactly
// the content of blob i. The process has ended when EachBlob returns.
func (g *Git) EachBlob(ctx context.Context, oids []string, visit func(i int, size int64, r io.Reader) error) (err error) {
	if len(oids) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := g.Run(ctx, strings.NewReader(strings.Join(oids, "\n")+"\n"), pw, "cat-file", "--batch", "--buffer")
		pw.CloseWithError(err)
		done <- err
	}()
	defer func() {
		if err != nil {
			cancel()
		}
		pr.Close()
		if gitErr := <-done; err == nil {
			err = gitErr
		}
	}()
	in := bufio.NewReaderSize(pr, 256<<10)
	for i, oid := range oids {
		head, err := in.ReadString('\n')
		if err != nil {
			return fmt.Errorf("read object %s: %w", oid, err)
		}
		var size int64
		if n, _ := fmt.Sscanf(head, oid+" blob %d\n", &size); n != 1 || size < 0 {
			return fmt.Errorf("object %s is not a local blob", oid)
		}
		body := &io.LimitedReader{R: in, N: size}
		if err := visit(i, size, body); err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, body); err != nil || body.N != 0 {
			return fmt.Errorf("object %s ended early", oid)
		}
		if b, err := in.ReadByte(); err != nil || b != '\n' {
			return fmt.Errorf("object %s ended early", oid)
		}
	}
	if _, err := in.ReadByte(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("git sent more than expected: %v", err)
	}
	return nil
}
