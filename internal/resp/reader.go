package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

// These limits protect this MVP implementation from untrusted input resource
// exhaustion. They are not intended to model complete Redis protocol limits.
const (
	// maxRequestArrayLen is an implementation guard, not a complete Redis protocol limit.
	maxRequestArrayLen = 1024
	// maxRequestArgsBytes caps decoded argument bytes for one request.
	maxRequestArgsBytes = 512 * 1024
	// maxBulkStringLen caps one bulk string and must not exceed maxRequestArgsBytes.
	maxBulkStringLen = maxRequestArgsBytes
	// maxLineLen caps RESP line payloads before CRLF framing.
	maxLineLen = 1024
)

// Request represents a parsed RESP command request.
type Request struct {
	Args [][]byte
}

// ReadRequest parses one RESP request array from r.
func ReadRequest(r *bufio.Reader) (Request, error) {
	typ, err := r.ReadByte()
	if err != nil {
		return Request{}, err
	}
	if typ != '*' {
		return Request{}, fmt.Errorf("expected array request, got %q", typ)
	}

	length, err := readLength(r)
	if err != nil {
		return Request{}, err
	}
	if length <= 0 {
		return Request{}, fmt.Errorf("request array must not be empty")
	}
	if length > maxRequestArrayLen {
		return Request{}, fmt.Errorf("request array length %d exceeds maximum %d", length, maxRequestArrayLen)
	}

	remainingBudget := int64(maxRequestArgsBytes)
	args := make([][]byte, 0, int(length))
	for i := int64(0); i < length; i++ {
		arg, err := readRequestArg(r, remainingBudget)
		if err != nil {
			return Request{}, err
		}
		remainingBudget -= int64(len(arg))
		args = append(args, arg)
	}

	return Request{Args: args}, nil
}

func readRequestArg(r *bufio.Reader, remainingBudget int64) ([]byte, error) {
	typ, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	switch typ {
	case '$':
		return readBulkStringArg(r, remainingBudget)
	case '+':
		return readSimpleStringArg(r, remainingBudget)
	case '*':
		return nil, fmt.Errorf("nested arrays are not supported")
	default:
		return nil, fmt.Errorf("unsupported request argument type %q", typ)
	}
}

func readSimpleStringArg(r *bufio.Reader, remainingBudget int64) ([]byte, error) {
	arg, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if int64(len(arg)) > remainingBudget {
		return nil, fmt.Errorf("request arguments exceed maximum size %d", maxRequestArgsBytes)
	}
	for _, b := range arg {
		if b == '\r' || b == '\n' {
			return nil, fmt.Errorf("simple string contains invalid line break")
		}
	}
	return arg, nil
}

func readBulkStringArg(r *bufio.Reader, remainingBudget int64) ([]byte, error) {
	length, err := readLength(r)
	if err != nil {
		return nil, err
	}
	if length < 0 {
		return nil, fmt.Errorf("null bulk strings are not supported")
	}
	if length > maxBulkStringLen {
		return nil, fmt.Errorf("bulk string length %d exceeds maximum %d", length, maxBulkStringLen)
	}
	if length > remainingBudget {
		return nil, fmt.Errorf("request arguments exceed maximum size %d", maxRequestArgsBytes)
	}

	arg := make([]byte, int(length))
	if _, err := io.ReadFull(r, arg); err != nil {
		return nil, err
	}
	if err := readCRLF(r); err != nil {
		return nil, err
	}

	return arg, nil
}

func readLength(r *bufio.Reader) (int64, error) {
	line, err := readLine(r)
	if err != nil {
		return 0, err
	}

	length, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid RESP length %q", line)
	}
	return length, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line := make([]byte, 0, maxLineLen)
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == '\n' {
			if len(line) == 0 || line[len(line)-1] != '\r' {
				return nil, fmt.Errorf("invalid RESP line ending")
			}
			return line[:len(line)-1], nil
		}

		line = append(line, b)
		if len(line) > maxLineLen+1 || len(line) == maxLineLen+1 && b != '\r' {
			return nil, fmt.Errorf("RESP line exceeds maximum length %d", maxLineLen)
		}
	}
}

func readCRLF(r *bufio.Reader) error {
	crlf := make([]byte, len("\r\n"))
	if _, err := io.ReadFull(r, crlf); err != nil {
		return err
	}
	if string(crlf) != "\r\n" {
		return fmt.Errorf("invalid RESP bulk string ending")
	}
	return nil
}
