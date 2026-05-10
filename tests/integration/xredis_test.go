package integration_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"xredis/internal/command"
	"xredis/internal/config"
	"xredis/internal/server"
	"xredis/internal/store"
)

func TestXRedisEndToEndAcceptance(t *testing.T) {
	srv := startServer(t)

	conn := dialServer(t, srv.Addr().String())
	t.Cleanup(func() {
		_ = conn.Close()
	})
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("PING"), "+PONG\r\n")
	assertResponse(t, conn, reader, respCommand("SET", "hello", "world"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("GET", "hello"), "$5\r\nworld\r\n")
	assertResponse(t, conn, reader, respCommand("EXISTS", "hello", "missing"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("TTL", "missing"), ":-2\r\n")
	assertResponse(t, conn, reader, respCommand("TTL", "hello"), ":-1\r\n")
	assertResponse(t, conn, reader, respCommand("EXPIRE", "hello", "1"), ":1\r\n")

	ttl := readIntegerResponse(t, conn, reader, respCommand("TTL", "hello"))
	if ttl != 0 && ttl != 1 {
		t.Fatalf("expected TTL after EXPIRE to be 0 or 1, got %d", ttl)
	}

	waitForResponse(t, conn, reader, respCommand("GET", "hello"), "$-1\r\n", 3*time.Second, 25*time.Millisecond)
	assertResponse(t, conn, reader, respCommand("DEL", "hello"), ":0\r\n")
	assertResponse(t, conn, reader, respCommand("SET", "bye", "now"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("DEL", "bye"), ":1\r\n")
}

func startServer(t *testing.T) *server.Server {
	t.Helper()

	cfg := config.Config{
		Bind:            "127.0.0.1",
		Port:            0,
		ReadTimeout:     2 * time.Second,
		WriteTimeout:    2 * time.Second,
		CleanupInterval: 50 * time.Millisecond,
		AOFEnabled:      false,
	}
	st := store.New()
	stopCleanup := st.StartCleanup(cfg.CleanupInterval)
	t.Cleanup(stopCleanup)

	dispatcher := command.NewDispatcher(st)
	srv := server.New(cfg, dispatcher)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	})

	return srv
}

func dialServer(t *testing.T, addr string) net.Conn {
	t.Helper()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("Dial returned error: %v", err)
	}
	return conn
}

func assertResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request, want string) {
	t.Helper()

	got := sendAndRead(t, conn, reader, request)
	if got != want {
		t.Fatalf("expected response %q, got %q", want, got)
	}
}

func readIntegerResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) int64 {
	t.Helper()

	got := sendAndRead(t, conn, reader, request)
	if !strings.HasPrefix(got, ":") || !strings.HasSuffix(got, "\r\n") {
		t.Fatalf("expected integer response, got %q", got)
	}
	value, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(got, ":"), "\r\n"), 10, 64)
	if err != nil {
		t.Fatalf("invalid integer response %q: %v", got, err)
	}
	return value
}

func sendAndRead(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) string {
	t.Helper()

	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetReadDeadline returned error: %v", err)
	}
	response, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read response returned error: %v", err)
	}
	return response
}

func readRESPResponse(reader *bufio.Reader) (string, error) {
	prefix, err := reader.ReadByte()
	if err != nil {
		return "", err
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	response := string(append([]byte{prefix}, []byte(line)...))
	if prefix != '$' {
		return response, nil
	}

	length, err := strconv.Atoi(strings.TrimSuffix(line, "\r\n"))
	if err != nil {
		return "", err
	}
	if length < 0 {
		return response, nil
	}

	body := make([]byte, length+2)
	if _, err := io.ReadFull(reader, body); err != nil {
		return "", err
	}
	return response + string(body), nil
}

func waitForResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request, want string, timeout, interval time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var last string
	for {
		last = sendAndRead(t, conn, reader, request)
		if last == want {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("waitForResponse: expected %q within %v, last got %q", want, timeout, last)
		}
		time.Sleep(interval)
	}
}

func respCommand(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return b.String()
}
