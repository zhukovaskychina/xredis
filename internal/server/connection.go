package server

import (
	"bufio"
	"errors"
	"io"
	"net"
	"time"

	"xredis/internal/resp"
)

func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		s.removeConn(conn)
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	for {
		if s.cfg.ReadTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout)); err != nil {
				return
			}
		}

		request, err := resp.ReadRequest(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return
			}
			_ = s.writeResponse(conn, resp.Error("ERR protocol error"))
			return
		}

		if err := s.writeResponse(conn, s.dispatcher.Dispatch(request.Args)); err != nil {
			return
		}
	}
}

func (s *Server) writeResponse(conn net.Conn, value resp.Value) error {
	if s.cfg.WriteTimeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout)); err != nil {
			return err
		}
	}
	return resp.Encode(conn, value)
}
