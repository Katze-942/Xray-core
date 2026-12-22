//go:build !openbsd

package buf_test

import (
	"bytes"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type tcpReadCounter struct{ atomic.Int64 }

func (c *tcpReadCounter) Value() int64      { return c.Load() }
func (c *tcpReadCounter) Set(v int64) int64 { return c.Swap(v) }

func TestAdaptiveTCPRead(t *testing.T) {
	counter := new(tcpReadCounter)
	r := buf.NewReadVReader(new(net.TCPConn), nil, counter)
	other := buf.NewReadVReader(new(net.TCPConn), nil, nil)
	// Script the read boundaries independently of TCP segmentation.
	var total int64
	for _, step := range []struct{ n, capacity int32 }{
		{1, buf.Size}, {buf.Size, buf.Size}, {32768, 32768}, {buf.Size, 32768}, {1, 32768}, {buf.Size, buf.Size},
	} {
		data := bytes.Repeat([]byte{42}, int(step.n))
		r.Reader = bytes.NewReader(data)
		mb, err := r.ReadMultiBuffer()
		if err != nil || len(mb) != 1 || mb[0].Cap() != step.capacity || !bytes.Equal(mb[0].Bytes(), data) {
			t.Fatalf("read %d bytes, want capacity %d, got len %d, err %v", step.n, step.capacity, mb.Len(), err)
		}
		buf.ReleaseMulti(mb)
		total += int64(step.n)
		if counter.Value() != total {
			t.Fatalf("counted %d bytes, want %d", counter.Value(), total)
		}
	}
	other.Reader = bytes.NewReader([]byte{1})
	mb, err := other.ReadMultiBuffer()
	if err != nil || len(mb) != 1 || mb[0].Cap() != buf.Size {
		t.Fatal("second stream did not start small")
	}
	buf.ReleaseMulti(mb)
	mb, err = r.ReadMultiBuffer()
	if err != io.EOF || !mb.IsEmpty() || counter.Value() != total {
		t.Fatalf("unexpected EOF result: %v, %d", err, mb.Len())
	}
}
