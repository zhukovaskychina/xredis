package resp

import (
	"fmt"
	"io"
	"strconv"
)

func Encode(w io.Writer, value Value) error {
	switch value.typ {
	case valueTypeSimpleString:
		_, err := io.WriteString(w, "+"+value.text+"\r\n")
		return err
	case valueTypeError:
		_, err := io.WriteString(w, "-"+value.text+"\r\n")
		return err
	case valueTypeInteger:
		_, err := io.WriteString(w, ":"+strconv.FormatInt(value.integer, 10)+"\r\n")
		return err
	case valueTypeBulkString:
		if _, err := fmt.Fprintf(w, "$%d\r\n", len(value.bulk)); err != nil {
			return err
		}
		if _, err := w.Write(value.bulk); err != nil {
			return err
		}
		_, err := io.WriteString(w, "\r\n")
		return err
	case valueTypeNullBulkString:
		_, err := io.WriteString(w, "$-1\r\n")
		return err
	case valueTypeArray:
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(value.array)); err != nil {
			return err
		}
		for _, item := range value.array {
			if err := Encode(w, item); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown RESP value type %d", value.typ)
	}
}
