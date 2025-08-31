package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
)

// custom RESP protocol
func (p *Peer) ReadRESP() (interface{}, error) {
	line, err := p.reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		slog.Error("invalid RESP format")
		return nil, errors.New("invalid RESP format")
	}
	slog.Info(string(line))

	typ := line[0]
	data := line[1 : len(line)-2]

	switch typ {
	case '+':
		return string(data), nil
	case '-':
		return nil, errors.New(string(data))
	case ':':
		i, err := strconv.ParseInt(string(data), 10, 64)
		return i, err
	case '$':
		length, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil {
			return nil, err
		}
		if length == -1 {
			return nil, nil
		}
		buf := make([]byte, length)
		_, err = io.ReadFull(p.reader, buf)
		if err != nil {
			return nil, err
		}
		crlf := make([]byte, 2)
		_, err = io.ReadFull(p.reader, crlf)
		if err != nil || crlf[0] != '\r' || crlf[1] != '\n' {
			return nil, fmt.Errorf("invalid CRLF")
		}
		return buf, nil
	case '*':
		count, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil {
			return nil, err
		}
		if count == -1 {
			return nil, nil
		}
		arr := make([]interface{}, count)
		for i := 0; i < int(count); i++ {
			val, err := p.ReadRESP()
			if err != nil {
				return nil, err
			}
			arr[i] = val
		}
		return arr, nil
	default:
		err := errors.New("unknown RESP type")
		slog.Error("unknown RESP type: %c", string(typ), err)
		return nil, err
	}
}

func (s *Server) InputByteValidator(msg Message) {
	if len(msg.Cmd) == 0 {
		msg.peer.sendError("invalid command")
	}
	cmdByte, ok := msg.Cmd[0].([]byte)
	if !ok {
		msg.peer.sendError("invalid command name")
	}

	cmd := strings.ToUpper(string(cmdByte))
	switch cmd {
	case "PING":
		if len(msg.Cmd) == 1 {
			// return PONG
			if err := msg.peer.sendSimpleString("PONG"); err != nil {
				slog.Error("send error", "err", err)
			}
		} else if len(msg.Cmd) == 2 {
			arg, ok := msg.Cmd[1].([]byte)
			if !ok {
				msg.peer.sendError("invalid arg")
			}
			if err := msg.peer.sendBulkString(arg); err != nil {
				slog.Error("send error", "err", err)
			}
		} else {
			msg.peer.sendError("wrong number of args")
		}
	case "ECHO":
		if len(msg.Cmd) != 2 {
			msg.peer.sendError("wrong number of args")
		}
		arg, ok := msg.Cmd[1].([]byte)
		if !ok {
			msg.peer.sendError("invalid arg")
		}
		if err := msg.peer.sendBulkString(arg); err != nil {
			slog.Error("send error", "err", err)
		}
	case "SET":
		if len(msg.Cmd) != 3 {
			msg.peer.sendError("wrong number of args")
		}

		key, ok1 := msg.Cmd[1].([]byte)
		val, ok2 := msg.Cmd[2].([]byte)

		if !ok1 || !ok2 {
			msg.peer.sendError("invalid arg")
		}

		s.mu.Lock()
		s.storage[string(key)] = val
		s.mu.Unlock()

		// reponse OK
		if err := msg.peer.sendSimpleString("OK"); err != nil {
			slog.Error("send error", "err", err)
		}
	case "GET":
		if len(msg.Cmd) != 2 {
			slog.Error("wrong number of args")
		}

		key, ok := msg.Cmd[1].([]byte)
		if !ok {
			msg.peer.sendError("invalid arg")
		}

		s.mu.Lock()
		val, exists := s.storage[string(key)]
		s.mu.Unlock()
		if !exists {
			if err := msg.peer.sendBulkString(nil); err != nil {
				slog.Error("send error", "err", err)
			}
		} else {
			if err := msg.peer.sendBulkString(val); err != nil {
				slog.Error("send error", "err", err)
			}
		}
	default:
		msg.peer.sendError("unknown command")
	}
	slog.Info("received command", "cmd", string(cmdByte), "remoteAddr", msg.peer.conn.RemoteAddr().String())
}

func (p *Peer) sendSimpleString(str string) error {
	_, err := fmt.Fprintf(p.conn, "+%s\r\n", str)
	return err
}

func (p *Peer) sendError(msg string) error {
	_, err := fmt.Fprintf(p.conn, "-ERR %s\r\n", msg)
	return err
}

func (p *Peer) sendBulkString(byt []byte) error {
	if byt == nil {
		_, err := p.conn.Write([]byte("$-1\r\n"))
		return err
	}
	_, err := fmt.Fprintf(p.conn, "$%d\r\n", len(byt))
	if err != nil {
		return err
	}
	_, err = p.conn.Write(byt)
	if err != nil {
		return err
	}
	_, err = p.conn.Write([]byte("\r\n"))
	return err
}
