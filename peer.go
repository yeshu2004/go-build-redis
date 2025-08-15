package main

import (
	"fmt"
	"log/slog"
	"net"
)

type Peer struct {
	conn net.Conn
	msgChan chan Message
	delChan chan *Peer
}

func NewPeer(conn net.Conn) *Peer{
	return &Peer{
		conn: conn,
		msgChan: make(chan Message),
		delChan: make(chan *Peer),
	}
}
func (p *Peer)readLoop() error{
	buf := make([]byte, 1024)
	for{
		n, err := p.conn.Read(buf)
		if err != nil{
			slog.Error("peer read error", "error", err)
			return err
		}
		
		fmt.Println(string(buf[:n]))
		// msgBuf := make([]byte, n)
		// copy(msgBuf, buf[:n])
	}
}