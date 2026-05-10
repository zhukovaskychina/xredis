package resp_test

import (
	"bytes"
	"testing"

	"xredis/internal/resp"
)

func TestBulkBytesAccessor(t *testing.T) {
	payload := []byte{0x00, 0xff, 0x10, 'a'}
	v := resp.BulkString(payload)
	got, ok := v.BulkBytes()
	if !ok {
		t.Fatal("BulkBytes() ok=false on bulk string")
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("BulkBytes()=%v want %v", got, payload)
	}

	if _, ok := resp.SimpleString("PONG").BulkBytes(); ok {
		t.Fatal("BulkBytes() ok=true on simple string")
	}
	if _, ok := resp.NullBulkString().BulkBytes(); ok {
		t.Fatal("BulkBytes() ok=true on null bulk")
	}
	if _, ok := resp.Integer(42).BulkBytes(); ok {
		t.Fatal("BulkBytes() ok=true on integer")
	}
	if _, ok := resp.Error("ERR").BulkBytes(); ok {
		t.Fatal("BulkBytes() ok=true on error")
	}
	if _, ok := resp.Array().BulkBytes(); ok {
		t.Fatal("BulkBytes() ok=true on array")
	}
}

func TestArrayElementsAccessor(t *testing.T) {
	a := resp.Array(resp.BulkString([]byte("x")), resp.Integer(1))
	elements, ok := a.ArrayElements()
	if !ok || len(elements) != 2 {
		t.Fatalf("ArrayElements ok=%v len=%d want (true,2)", ok, len(elements))
	}
	if got, _ := elements[0].BulkBytes(); string(got) != "x" {
		t.Fatalf("elements[0] = %q want x", got)
	}
	if elements[1].IntegerValue() != 1 {
		t.Fatalf("elements[1] integer = %d want 1", elements[1].IntegerValue())
	}

	if _, ok := resp.SimpleString("PONG").ArrayElements(); ok {
		t.Fatal("ArrayElements ok=true on simple string")
	}
	if _, ok := resp.BulkString([]byte("x")).ArrayElements(); ok {
		t.Fatal("ArrayElements ok=true on bulk string")
	}
}
