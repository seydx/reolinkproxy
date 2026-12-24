package bridge

import (
	"net"
	"sync"
)

const (
	videoPayloadType = 96
	maxBatchBytes    = 64 << 10
)

func listenBatched(network string, address string) (net.Listener, error) {
	listener, err := net.Listen(network, address)
	if err != nil {
		return nil, err
	}
	return &batchListener{Listener: listener}, nil
}

type batchListener struct {
	net.Listener
}

func (l *batchListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &batchConn{Conn: conn}, nil
}

// batchConn sends the RTP packets of one video frame in one write. The server
// hands them over one by one, and each write costs a syscall here and a wakeup
// in the reader.
type batchConn struct {
	net.Conn

	mu      sync.Mutex
	pending []byte
}

// Write holds back video packets until the last one of the frame, everything
// else goes out at once together with what is waiting.
func (c *batchConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	hold := continuesVideoFrame(p)
	if len(c.pending) == 0 && !hold {
		return c.Conn.Write(p)
	}

	c.pending = append(c.pending, p...)
	if hold && len(c.pending) < maxBatchBytes {
		return len(p), nil
	}

	_, err := c.Conn.Write(c.pending)
	c.pending = c.pending[:0]
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

// continuesVideoFrame reports whether p is an interleaved RTP packet with more
// packets of the same video frame behind it.
func continuesVideoFrame(p []byte) bool {
	const (
		interleavedHeader = 4
		rtpHeader         = 12
	)
	if len(p) < interleavedHeader+rtpHeader || p[0] != '$' || p[1]%2 != 0 {
		return false
	}
	marker := p[interleavedHeader+1]&0x80 != 0
	return !marker && p[interleavedHeader+1]&0x7F == videoPayloadType
}
