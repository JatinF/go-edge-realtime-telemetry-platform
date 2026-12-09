package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	framed, err := frameEncode([]byte("abc"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Read(bytes.NewReader(framed), 64)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abc" {
		t.Fatalf("got %q", got)
	}
}

func frameEncode(payload []byte) ([]byte, error) { return Encode(payload) }

func TestTooLargeDoesNotReadBody(t *testing.T) {
	var hdr [4]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = 0, 1, 0, 1 // 65537, one past 64 KiB
	r := &stopReader{t: t, rest: hdr[:]}
	_, err := Read(r, 64*1024)
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err %v", err)
	}
}

type stopReader struct {
	t    *testing.T
	rest []byte
}

func (r *stopReader) Read(p []byte) (int, error) {
	if len(r.rest) == 0 {
		r.t.Fatal("reader used after the length prefix")
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	if len(r.rest) == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestEmpty(t *testing.T) {
	_, err := Encode(nil)
	if !errors.Is(err, ErrEmpty) {
		t.Fatal(err)
	}
}
