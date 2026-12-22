package pipe_test

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/pipe"
)

func TestQueuedBytes(t *testing.T) {
	r, w := pipe.New(pipe.WithSizeLimit(3), pipe.DiscardOverflow())
	write := func(s string) {
		t.Helper()
		if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte(s))}); err != nil {
			t.Fatal(err)
		}
	}
	write("abc")
	write("de") // The existing limit allows one write at the boundary.
	write("discard")
	if n := w.Len(); n != 5 {
		t.Fatalf("queued %d bytes, want 5", n)
	}
	mb, err := r.ReadMultiBufferTimeout(time.Second)
	if err != nil || mb.String() != "abcde" || w.Len() != 0 {
		t.Fatalf("read %q, err %v, queued %d", mb.String(), err, w.Len())
	}
	buf.ReleaseMulti(mb)
	write("next")
	r.Interrupt()
	if w.Len() != 0 {
		t.Fatal("interrupt did not clear the queue")
	}
}

func TestConcurrentDrain(t *testing.T) {
	r, w := pipe.New(pipe.WithSizeLimit(32))
	defer r.Interrupt()
	var writers sync.WaitGroup
	for i := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for j := range 200 {
				if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{byte(i), byte(j)})}); err != nil {
					return
				}
				_ = w.Len()
			}
		}()
	}
	go func() { writers.Wait(); w.Close() }()
	var next [4]int
	for {
		mb, err := r.ReadMultiBufferTimeout(3 * time.Second)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range mb {
			data := x.Bytes()
			if len(data) != 2 || int(data[0]) >= len(next) || int(data[1]) != next[data[0]] {
				t.Fatalf("unexpected payload %v", data)
			}
			next[data[0]]++
		}
		buf.ReleaseMulti(mb)
	}
	if next != [4]int{200, 200, 200, 200} || w.Len() != 0 {
		t.Fatalf("received %v, queued %d", next, w.Len())
	}
}
