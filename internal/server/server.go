package server

import (
	"context"
	"log"
	"net"
	"sync"
)

type Server struct {
	handler  *Handler
	listener net.Listener
	wg       sync.WaitGroup
	shutdown chan struct{}
	done     chan struct{}
}

func NewServer(handler *Handler, listener net.Listener) *Server {
	return &Server{
		handler:  handler,
		listener: listener,
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
	}
}

func New(handler *Handler, listener net.Listener) *Server {
	return &Server{
		handler:  handler,
		listener: listener,
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
	}
}

func (s *Server) Start() error {
	log.Printf("listening on %s", s.listener.Addr().String())
	defer close(s.done)

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.shutdown:
				return nil // clean shutdown
			default:
				return err // real error
			}
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer c.Close()
			s.handler.HandleConn(c) // handles the connection loop
		}(conn)
	}
}

// shutdown stops accepting new connections, wait for in-flight ones to finish, then returns
func (s *Server) Shutdown(ctx context.Context) error {
	close(s.shutdown)
	s.listener.Close()

	// Wait for all handlers to finish, respecting the context deadline
	waitCh := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(waitCh)
	}()

	select {
	case <-waitCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// address returns the actual address the server is listening on .
func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}
