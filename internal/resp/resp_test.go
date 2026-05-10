package resp_test

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"xredis/internal/resp"
)

var errWriterFailure = errors.New("writer failure")

func TestEncodeSimpleString(t *testing.T) {
	assertEncoded(t, resp.SimpleString("OK"), "+OK\r\n")
}

func TestEncodeEmptySimpleString(t *testing.T) {
	assertEncoded(t, resp.SimpleString(""), "+\r\n")
}

func TestEncodeRejectsZeroValue(t *testing.T) {
	var got bytes.Buffer

	if err := resp.Encode(&got, resp.Value{}); err == nil {
		t.Fatalf("expected zero value to return error, encoded %q", got.String())
	}
}

func TestEncodeError(t *testing.T) {
	assertEncoded(t, resp.Error("ERR unknown command"), "-ERR unknown command\r\n")
}

func TestEncodeInteger(t *testing.T) {
	assertEncoded(t, resp.Integer(1), ":1\r\n")
	assertEncoded(t, resp.Integer(-1), ":-1\r\n")
}

func TestEncodeBulkString(t *testing.T) {
	assertEncoded(t, resp.BulkString([]byte("hello")), "$5\r\nhello\r\n")
}

func TestEncodeBinarySafeBulkString(t *testing.T) {
	assertEncoded(t, resp.BulkString([]byte{'a', 0, 'b'}), "$3\r\na\x00b\r\n")
}

func TestEncodeBulkStringCopiesInput(t *testing.T) {
	input := []byte("hello")
	value := resp.BulkString(input)
	input[0] = 'j'

	assertEncoded(t, value, "$5\r\nhello\r\n")
}

func TestEncodeEmptyBulkString(t *testing.T) {
	assertEncoded(t, resp.BulkString([]byte{}), "$0\r\n\r\n")
}

func TestEncodeNullBulkString(t *testing.T) {
	assertEncoded(t, resp.NullBulkString(), "$-1\r\n")
}

func TestValueIsErrorAndMessage(t *testing.T) {
	errorValue := resp.Error("ERR foo")
	if !errorValue.IsError() {
		t.Fatalf("expected Error value to report IsError=true")
	}
	if got := errorValue.ErrorMessage(); got != "ERR foo" {
		t.Fatalf("expected ErrorMessage to be %q, got %q", "ERR foo", got)
	}

	simpleValue := resp.SimpleString("OK")
	if simpleValue.IsError() {
		t.Fatalf("expected SimpleString value to report IsError=false")
	}
	if got := simpleValue.ErrorMessage(); got != "" {
		t.Fatalf("expected non-error ErrorMessage to be empty, got %q", got)
	}
}

func TestValueIsIntegerAndValue(t *testing.T) {
	integerValue := resp.Integer(42)
	if !integerValue.IsInteger() {
		t.Fatalf("expected Integer value to report IsInteger=true")
	}
	if got := integerValue.IntegerValue(); got != 42 {
		t.Fatalf("expected IntegerValue to be %d, got %d", int64(42), got)
	}

	errorValue := resp.Error("ERR foo")
	if errorValue.IsInteger() {
		t.Fatalf("expected Error value to report IsInteger=false")
	}
	if got := errorValue.IntegerValue(); got != 0 {
		t.Fatalf("expected non-integer IntegerValue to be 0, got %d", got)
	}
}

func TestValueZeroValueAccessors(t *testing.T) {
	var value resp.Value

	if value.IsError() {
		t.Fatalf("expected zero-value IsError=false")
	}
	if value.IsInteger() {
		t.Fatalf("expected zero-value IsInteger=false")
	}
	if got := value.ErrorMessage(); got != "" {
		t.Fatalf("expected zero-value ErrorMessage to be empty, got %q", got)
	}
	if got := value.IntegerValue(); got != 0 {
		t.Fatalf("expected zero-value IntegerValue to be 0, got %d", got)
	}
}

func TestValueAccessorsForOtherTypes(t *testing.T) {
	values := []resp.Value{
		resp.BulkString([]byte("hello")),
		resp.NullBulkString(),
		resp.Array(resp.Integer(1)),
		resp.SimpleString("OK"),
	}

	for i, value := range values {
		if value.IsError() {
			t.Fatalf("value %d: expected IsError=false", i)
		}
		if value.IsInteger() {
			t.Fatalf("value %d: expected IsInteger=false", i)
		}
		if got := value.ErrorMessage(); got != "" {
			t.Fatalf("value %d: expected ErrorMessage to be empty, got %q", i, got)
		}
		if got := value.IntegerValue(); got != 0 {
			t.Fatalf("value %d: expected IntegerValue to be 0, got %d", i, got)
		}
	}
}

func TestEncodeArray(t *testing.T) {
	value := resp.Array(
		resp.BulkString([]byte("foo")),
		resp.BulkString([]byte("bar")),
	)

	assertEncoded(t, value, "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
}

func TestArrayOfBulks(t *testing.T) {
	cases := []struct {
		name  string
		input [][]byte
		want  string
	}{
		{name: "empty", input: [][]byte{}, want: "*0\r\n"},
		{name: "single", input: [][]byte{[]byte("foo")}, want: "*1\r\n$3\r\nfoo\r\n"},
		{
			name:  "multi-binary-safe",
			input: [][]byte{[]byte("a\r\n"), []byte("")},
			want:  "*2\r\n$3\r\na\r\n\r\n$0\r\n\r\n",
		},
		{name: "nil-element", input: [][]byte{nil}, want: "*1\r\n$0\r\n\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got bytes.Buffer
			if err := resp.Encode(&got, resp.ArrayOfBulks(tc.input)); err != nil {
				t.Fatalf("Encode returned error: %v", err)
			}
			if got.String() != tc.want {
				t.Fatalf("encoded RESP mismatch\nwant: %q\n got: %q", tc.want, got.String())
			}
		})
	}
}

func TestArrayOfStrings(t *testing.T) {
	var got bytes.Buffer
	if err := resp.Encode(&got, resp.ArrayOfStrings([]string{"OK", "error", ""})); err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}

	want := "*3\r\n$2\r\nOK\r\n$5\r\nerror\r\n$0\r\n\r\n"
	if got.String() != want {
		t.Fatalf("encoded RESP mismatch\nwant: %q\n got: %q", want, got.String())
	}
}

func TestEncodeReturnsWriterError(t *testing.T) {
	writer := &failingWriter{failAfter: len("$5\r\n")}

	err := resp.Encode(writer, resp.BulkString([]byte("hello")))
	if !errors.Is(err, errWriterFailure) {
		t.Fatalf("expected writer error, got %v", err)
	}
}

func TestReadRequestParsesBulkStringArray(t *testing.T) {
	request, err := resp.ReadRequest(bufio.NewReader(bytes.NewBufferString("*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n")))
	if err != nil {
		t.Fatalf("ReadRequest returned error: %v", err)
	}

	assertRequestArgs(t, request, []byte("PING"), []byte("hello"))
}

func TestReadRequestAcceptsSimpleStringCommandName(t *testing.T) {
	request, err := resp.ReadRequest(bufio.NewReader(bytes.NewBufferString("*2\r\n+PING\r\n$5\r\nhello\r\n")))
	if err != nil {
		t.Fatalf("ReadRequest returned error: %v", err)
	}

	assertRequestArgs(t, request, []byte("PING"), []byte("hello"))
}

func TestReadRequestPreservesBinarySafeBulkStrings(t *testing.T) {
	request, err := resp.ReadRequest(bufio.NewReader(bytes.NewBufferString("*2\r\n$3\r\na\x00b\r\n$0\r\n\r\n")))
	if err != nil {
		t.Fatalf("ReadRequest returned error: %v", err)
	}

	assertRequestArgs(t, request, []byte{'a', 0, 'b'}, []byte{})
}

func TestReadRequestRejectsEmptyArray(t *testing.T) {
	assertReadRequestError(t, "*0\r\n")
}

func TestReadRequestRejectsNestedArrays(t *testing.T) {
	assertReadRequestError(t, "*1\r\n*1\r\n$4\r\nPING\r\n")
}

func TestReadRequestRejectsNullBulkStringArguments(t *testing.T) {
	assertReadRequestError(t, "*1\r\n$-1\r\n")
}

func TestReadRequestRejectsMalformedBulkLength(t *testing.T) {
	assertReadRequestError(t, "*1\r\n$abc\r\nhello\r\n")
}

func TestReadRequestRejectsNonArrayTopLevel(t *testing.T) {
	assertReadRequestError(t, "$4\r\nPING\r\n")
}

func TestReadRequestRejectsOversizedArrayBeforeReadingElements(t *testing.T) {
	reader := bufio.NewReader(bytes.NewBufferString("*1025\r\n$4\r\nPING\r\n"))

	if request, err := resp.ReadRequest(reader); err == nil {
		t.Fatalf("expected ReadRequest error, got request %#v", request)
	}
	assertRemainingBytes(t, reader, "$4\r\nPING\r\n")
}

func TestReadRequestRejectsOversizedBulkStringBeforeReadingPayload(t *testing.T) {
	reader := bufio.NewReader(bytes.NewBufferString("*1\r\n$524289\r\nabc"))

	if request, err := resp.ReadRequest(reader); err == nil {
		t.Fatalf("expected ReadRequest error, got request %#v", request)
	}
	assertRemainingBytes(t, reader, "abc")
}

func TestReadRequestRejectsOverlongLineWithoutNewline(t *testing.T) {
	assertReadRequestError(t, "*1\r\n+"+strings.Repeat("a", 1025))
}

func TestReadRequestRejectsShortBulkPayload(t *testing.T) {
	assertReadRequestError(t, "*1\r\n$5\r\nabc")
}

func TestReadRequestRejectsBulkPayloadWithoutCRLFEnding(t *testing.T) {
	assertReadRequestError(t, "*1\r\n$3\r\nabcXX")
}

func TestReadRequestRejectsSimpleStringWithEmbeddedCR(t *testing.T) {
	assertReadRequestError(t, "*1\r\n+PI\rNG\r\n")
}

func TestReadRequestRejectsTotalSimpleStringArgumentBytesOverBudget(t *testing.T) {
	const (
		argCount = 513
		argLen   = 1024
	)

	var input strings.Builder
	input.WriteString("*513\r\n")
	arg := strings.Repeat("a", argLen)
	for i := 0; i < argCount; i++ {
		input.WriteByte('+')
		input.WriteString(arg)
		input.WriteString("\r\n")
	}

	assertReadRequestError(t, input.String())
}

func TestReadRequestAcceptsSimpleStringAtLineLimit(t *testing.T) {
	arg := strings.Repeat("a", 1024)

	request, err := resp.ReadRequest(bufio.NewReader(bytes.NewBufferString("*1\r\n+" + arg + "\r\n")))
	if err != nil {
		t.Fatalf("ReadRequest returned error: %v", err)
	}
	assertRequestArgs(t, request, []byte(arg))
}

func TestReadRequestRejectsCumulativeBulkBytesOverBudgetBeforeReadingPayload(t *testing.T) {
	var input strings.Builder
	input.WriteString("*2\r\n$524288\r\n")
	input.WriteString(strings.Repeat("a", 524288))
	input.WriteString("\r\n$1\r\nb\r\n")
	reader := bufio.NewReader(bytes.NewBufferString(input.String()))

	if request, err := resp.ReadRequest(reader); err == nil {
		t.Fatalf("expected ReadRequest error, got request with %d args", len(request.Args))
	}
	assertRemainingBytes(t, reader, "b\r\n")
}

func assertEncoded(t *testing.T, value resp.Value, want string) {
	t.Helper()

	var got bytes.Buffer
	if err := resp.Encode(&got, value); err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}
	if got.String() != want {
		t.Fatalf("encoded RESP mismatch\nwant: %q\n got: %q", want, got.String())
	}
}

func assertRequestArgs(t *testing.T, request resp.Request, want ...[]byte) {
	t.Helper()

	if len(request.Args) != len(want) {
		t.Fatalf("argument count mismatch\nwant: %d\n got: %d", len(want), len(request.Args))
	}
	for i := range want {
		if !bytes.Equal(request.Args[i], want[i]) {
			t.Fatalf("argument %d mismatch\nwant: %q\n got: %q", i, want[i], request.Args[i])
		}
	}
}

func assertReadRequestError(t *testing.T, input string) {
	t.Helper()

	if request, err := resp.ReadRequest(bufio.NewReader(bytes.NewBufferString(input))); err == nil {
		t.Fatalf("expected ReadRequest error, got request with %d args", len(request.Args))
	}
}

func assertRemainingBytes(t *testing.T, reader *bufio.Reader, want string) {
	t.Helper()

	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if string(got) != want {
		t.Fatalf("remaining bytes mismatch\nwant: %q\n got: %q", want, string(got))
	}
}

type failingWriter struct {
	written   int
	failAfter int
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.written >= w.failAfter {
		return 0, errWriterFailure
	}
	remaining := w.failAfter - w.written
	if len(p) > remaining {
		w.written += remaining
		return remaining, errWriterFailure
	}
	w.written += len(p)
	return len(p), nil
}
