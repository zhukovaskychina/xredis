package server_test

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"xredis/internal/command"
	"xredis/internal/config"
	"xredis/internal/server"
	"xredis/internal/store"
)

func TestServerPingOverTCP(t *testing.T) {
	srv := startTestServer(t)
	defer srv.Close()

	conn := dialServer(t, srv.Addr().String())
	defer conn.Close()
	reader := bufio.NewReader(conn)

	if got := sendAndRead(t, conn, reader, "*1\r\n$4\r\nPING\r\n"); got != "+PONG\r\n" {
		t.Fatalf("expected PONG response, got %q", got)
	}
}

func TestServerCommandFlowOverTCP(t *testing.T) {
	srv := startTestServer(t)
	defer srv.Close()

	conn := dialServer(t, srv.Addr().String())
	defer conn.Close()
	reader := bufio.NewReader(conn)

	tests := []struct {
		name string
		req  string
		want string
	}{
		{name: "SET", req: "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n", want: "+OK\r\n"},
		{name: "GET", req: "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", want: "$5\r\nvalue\r\n"},
		{name: "DEL", req: "*2\r\n$3\r\nDEL\r\n$3\r\nkey\r\n", want: ":1\r\n"},
		{name: "GET after DEL", req: "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", want: "$-1\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sendAndRead(t, conn, reader, tt.req); got != tt.want {
				t.Fatalf("expected %q, got %q", tt.want, got)
			}
		})
	}
}

func TestServerProtocolErrorClosesConnection(t *testing.T) {
	srv := startTestServer(t)
	defer srv.Close()

	conn := dialServer(t, srv.Addr().String())
	defer conn.Close()
	reader := bufio.NewReader(conn)

	if got := sendAndRead(t, conn, reader, "*1\r\n*0\r\n"); got != "-ERR protocol error\r\n" {
		t.Fatalf("expected protocol error response, got %q", got)
	}

	_, _ = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
	if err := conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline returned error: %v", err)
	}
	response, err := reader.ReadString('\n')
	if err == nil {
		t.Fatalf("expected connection to close after protocol error, got %q", response)
	}
	assertClosedReadError(t, err)
}

func TestServerReadTimeoutClosesConnectionWithoutProtocolError(t *testing.T) {
	cfg := config.Config{
		Bind:         "127.0.0.1",
		Port:         0,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: time.Second,
	}
	dispatcher := command.NewDispatcher(store.New())
	srv := server.New(cfg, dispatcher)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer srv.Close()

	conn := dialServer(t, srv.Addr().String())
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline returned error: %v", err)
	}

	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if n > 0 {
		t.Fatalf("expected no payload on idle read timeout, got %q", buf[:n])
	}
	if err == nil {
		t.Fatal("expected connection to be closed after server read timeout")
	}
	assertClosedReadError(t, err)
}

func TestServerCloseStopsAcceptingConnections(t *testing.T) {
	srv := startTestServer(t)
	addr := srv.Addr().String()

	if err := srv.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close returned error: %v", err)
	}

	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatalf("expected dial to fail after Close")
	}
}

func TestServerCloseClosesActiveConnections(t *testing.T) {
	srv := startTestServer(t)

	conn := dialServer(t, srv.Addr().String())
	defer conn.Close()
	reader := bufio.NewReader(conn)

	if got := sendAndRead(t, conn, reader, "*1\r\n$4\r\nPING\r\n"); got != "+PONG\r\n" {
		t.Fatalf("expected initial PONG response, got %q", got)
	}

	if err := srv.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline returned error: %v", err)
	}
	response, err := reader.ReadString('\n')
	if err == nil {
		t.Fatalf("expected active connection to close after server Close, got %q", response)
	}
	assertClosedReadError(t, err)
}

func startTestServer(t *testing.T) *server.Server {
	t.Helper()

	cfg := config.Config{
		Bind:         "127.0.0.1",
		Port:         0,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
	}
	dispatcher := command.NewDispatcher(store.New())
	srv := server.New(cfg, dispatcher)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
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

	length, err := strconv.Atoi(line[:len(line)-2])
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

func assertClosedReadError(t *testing.T, err error) {
	t.Helper()

	if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatalf("expected closed connection error, got timeout: %v", err)
	}
}
