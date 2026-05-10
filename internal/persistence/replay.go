package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"strings"

	"xredis/internal/resp"
)

type Dispatch func(args [][]byte) resp.Value

type countingReader struct {
	r             io.Reader
	fileBytesRead int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.fileBytesRead += int64(n)
	return n, err
}

func Replay(path string, dispatch Dispatch) (truncated bool, err error) {
	if dispatch == nil {
		return false, fmt.Errorf("aof policy: nil dispatch")
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() {
		if closeErr := file.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()

	cr := &countingReader{r: file}
	br := bufio.NewReader(cr)

	for {
		frameStart := cr.fileBytesRead - int64(br.Buffered())
		req, readErr := resp.ReadRequest(br)
		logicalAfter := cr.fileBytesRead - int64(br.Buffered())

		if readErr == nil {
			result := dispatch(req.Args)
			if result.IsError() {
				msg := result.ErrorMessage()
				if strings.HasPrefix(msg, "ERR unknown command") {
					return false, fmt.Errorf("aof policy: unknown command: %s", msg)
				}
				return false, fmt.Errorf("aof policy: semantic: %s", msg)
			}
			continue
		}

		if errors.Is(readErr, io.EOF) && logicalAfter == frameStart {
			return false, nil
		}

		if (errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)) && logicalAfter > frameStart {
			if truncErr := file.Truncate(frameStart); truncErr != nil {
				return false, truncErr
			}
			log.Printf("aof: truncated partial tail at offset %d", frameStart)
			return true, nil
		}

		return false, fmt.Errorf("aof format: %w", readErr)
	}
}
