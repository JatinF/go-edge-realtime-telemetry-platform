// Package frame is the TCP length-prefix codec.
package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ErrTooLarge means the declared length exceeds the configured maximum.
var ErrTooLarge = errors.New("frame too large")

// ErrEmpty means the peer sent a zero length.
var ErrEmpty = errors.New("empty frame")

// Encode writes a 4-byte big-endian length and then the payload.
func Encode(payload []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, ErrEmpty
	}
	if len(payload) > int(^uint32(0)) {
		return nil, ErrTooLarge
	}
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	copy(out[4:], payload)
	return out, nil
}

// Read reads one frame. A declared length above max does not allocate that many bytes.
func Read(r io.Reader, max int) ([]byte, error) {
	if max <= 0 {
		return nil, fmt.Errorf("max must be positive")
	}
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrEmpty
	}
	if int(n) > max {
		return nil, ErrTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
