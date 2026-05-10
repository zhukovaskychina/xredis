package resp

type valueType int

const (
	valueTypeInvalid valueType = iota
	valueTypeSimpleString
	valueTypeError
	valueTypeInteger
	valueTypeBulkString
	valueTypeNullBulkString
	valueTypeArray
)

// Value represents a RESP response value.
type Value struct {
	typ     valueType
	text    string
	integer int64
	bulk    []byte
	array   []Value
}

func SimpleString(value string) Value {
	return Value{typ: valueTypeSimpleString, text: value}
}

func Error(message string) Value {
	return Value{typ: valueTypeError, text: message}
}

func Integer(value int64) Value {
	return Value{typ: valueTypeInteger, integer: value}
}

func BulkString(value []byte) Value {
	return Value{typ: valueTypeBulkString, bulk: append([]byte(nil), value...)}
}

func NullBulkString() Value {
	return Value{typ: valueTypeNullBulkString}
}

func Array(values ...Value) Value {
	return Value{typ: valueTypeArray, array: append([]Value(nil), values...)}
}

func ArrayOfBulks(items [][]byte) Value {
	arr := make([]Value, len(items))
	for i, item := range items {
		arr[i] = BulkString(item)
	}
	return Array(arr...)
}

func ArrayOfStrings(items []string) Value {
	arr := make([]Value, len(items))
	for i, item := range items {
		arr[i] = BulkString([]byte(item))
	}
	return Array(arr...)
}

func (v Value) IsError() bool {
	return v.typ == valueTypeError
}

func (v Value) ErrorMessage() string {
	if !v.IsError() {
		return ""
	}
	return v.text
}

func (v Value) IsInteger() bool {
	return v.typ == valueTypeInteger
}

func (v Value) IntegerValue() int64 {
	if !v.IsInteger() {
		return 0
	}
	return v.integer
}

// BulkBytes returns the raw payload of a bulk-string value. Returns
// (nil, false) for any non-bulk-string value (including null bulk).
// Intended for tests that need byte-equality assertions on payloads.
func (v Value) BulkBytes() ([]byte, bool) {
	if v.typ != valueTypeBulkString {
		return nil, false
	}
	out := make([]byte, len(v.bulk))
	copy(out, v.bulk)
	return out, true
}

// ArrayElements returns a copy of the array's elements. Returns (nil, false)
// for any non-array value. Intended for tests.
func (v Value) ArrayElements() ([]Value, bool) {
	if v.typ != valueTypeArray {
		return nil, false
	}
	out := make([]Value, len(v.array))
	copy(out, v.array)
	return out, true
}
