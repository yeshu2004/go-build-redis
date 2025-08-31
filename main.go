package main

import (
	"fmt"
	"log"
	"log/slog"
	"net"
	"sync"
)

const defaultPort = ":5000"

type Message struct {
	peer *Peer
	Cmd  []interface{}
}

type Config struct {
	ListenAddr string
}

type Server struct {
	Config
	peers     map[*Peer]bool
	peerMu    sync.Mutex
	ln        net.Listener
	addPeerCh chan *Peer
	quitCh    chan struct{}
	msgCh     chan Message
	storage   map[string][]byte
	mu        sync.Mutex
}

func NewServer(cfg Config) *Server {
	if len(cfg.ListenAddr) == 0 {
		cfg.ListenAddr = defaultPort // default port assign
	}
	return &Server{
		Config:    cfg,
		peers:     make(map[*Peer]bool),
		addPeerCh: make(chan *Peer, 10),
		quitCh:    make(chan struct{}),
		msgCh:     make(chan Message, 100),
		storage:   make(map[string][]byte),
	}
}

func (s *Server) Init() error {
	ln, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return err
	}
	s.ln = ln
	go s.loop()

	slog.Info("serer runnnig", "listenAddr", s.ListenAddr)
	return s.acceptLoop()
}

func (s *Server) loop() {
	slog.Info("server loop started")
	for {
		select {
		case rawMsg := <-s.msgCh:
			// slog.Info("message received in loop", "message", string(rawMsg))
	
			s.InputByteValidator(rawMsg)

			fmt.Println(rawMsg)
		case peer := <-s.addPeerCh:
			s.peerMu.Lock()
			s.peers[peer] = true
			s.peerMu.Unlock()
		case <-s.quitCh:
			slog.Info("server loop exiting")
			return
		}
	}
}

func (s *Server) acceptLoop() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			slog.Error("ln accept error", "error", err)
			continue
		}
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	peer := NewPeer(conn, s)
	s.addPeerCh <- peer
	slog.Info("new peer connected", "remoteAddr", conn.RemoteAddr())
	if err := peer.readLoop(); err != nil {
		slog.Error("peer read error", "err", err, "remoteAddr", conn.RemoteAddr())
	}
}

func main() {
	server := NewServer(Config{})
	log.Fatal(server.Init())
}
