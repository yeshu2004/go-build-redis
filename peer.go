package main

import (
	// "fmt"
	"bufio"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
)

type Peer struct {
	conn net.Conn
	reader *bufio.Reader
	server *Server
}

func NewPeer(conn net.Conn, server *Server) *Peer{
	return &Peer{
		conn: conn,
		reader: bufio.NewReader(conn),
		server: server,
	}
}
func (p *Peer) readLoop() error {
	for {
		firstByte, err := p.reader.Peek(1)
		if err != nil {
			if err == io.EOF {
				break
			}
			slog.Error("peer peek error", "error", err)
			break
		}

		var val interface{}
		var parseErr error

		isRESP := false
		switch firstByte[0] {
		case '+', '-', ':', '$', '*':
			isRESP = true
			val, parseErr = p.ReadRESP()
			slog.Info("Received RESP message", "isRESP", strconv.FormatBool(isRESP))
		default:
			// plain text
			line, err := p.reader.ReadBytes('\n')
			if err != nil {
				slog.Error("peer read error", "error", err)
				break
			}

			if len(line) < 2 || line[len(line)-2] != '\r' {
				p.sendError("invalid format")
				continue
			}

			cmdLine := strings.TrimSpace(string(line[:len(line)-2]))
			if cmdLine == "" {
				continue
			}

			spaceIdx := strings.Index(cmdLine, " ")
			var cmdStr string
			var argsStr string
			if spaceIdx == -1 {
				cmdStr = cmdLine
			} else {
				cmdStr = cmdLine[:spaceIdx]
				argsStr = strings.TrimSpace(cmdLine[spaceIdx+1:])
			}

			cmd := strings.ToUpper(cmdStr)

			var arr []interface{}
			var errStr string

			switch cmd {
			case "PING":
				arr = append(arr, []byte("PING"))
				if argsStr != "" {
					arr = append(arr, []byte(argsStr))
				}
			case "ECHO":
				if argsStr == "" {
					errStr = "wrong number of args"
				} else {
					arr = []interface{}{[]byte("ECHO"), []byte(argsStr)}
				}
			case "GET":
				if argsStr == "" {
					errStr = "wrong number of args"
				} else {
					arr = []interface{}{[]byte("GET"), []byte(argsStr)}
				}
			case "SET":
				if argsStr == "" {
					errStr = "wrong number of args"
				} else {
					spaceIdx2 := strings.Index(argsStr, " ")
					if spaceIdx2 == -1 {
						errStr = "wrong number of args"
					} else {
						key := argsStr[:spaceIdx2]
						value := strings.TrimSpace(argsStr[spaceIdx2+1:])
						if value == "" {
							errStr = "wrong number of args"
						} else {
							arr = []interface{}{[]byte("SET"), []byte(key), []byte(value)}
						}
					}
				}
			default:
				errStr = "unknown command"
			}

			if errStr != "" {
				p.sendError(errStr)
				continue
			}

			val = arr
			parseErr = nil
		}

		if parseErr != nil {
			p.sendError("parse error: " + parseErr.Error())
			// To handle partial reads, but for simplicity, continue
			continue
		}

		arr, ok := val.([]interface{})
		if !ok {
			p.sendError("invalid command")
			continue
		}

		p.server.msgCh <- Message{peer: p, Cmd: arr}
	}
	p.server.peerMu.Lock()
	delete(p.server.peers, p)
	p.server.peerMu.Unlock()
	p.conn.Close()
	return nil
}