package pipe_test

import (
	"fmt"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/pipe"
)

// BenchmarkPipeStream runs a producer and a consumer with the amd64 default
// limit. Count delivered bytes so a short read can't inflate throughput.
func BenchmarkPipeStream(b *testing.B) {
	for _, size := range []int{128, 1200, 8192} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			r, w := pipe.New(pipe.WithSizeLimit(512 << 10))
			defer r.Interrupt()
			result := make(chan int64, 1)
			go func() {
				var n int64
				for {
					mb, err := r.ReadMultiBuffer()
					if err != nil {
						if err != io.EOF {
							b.Error(err)
						}
						result <- n
						return
					}
					n += int64(mb.Len())
					buf.ReleaseMulti(mb)
				}
			}()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				x := buf.New()
				x.Extend(int32(size))
				if err := w.WriteMultiBuffer(buf.MultiBuffer{x}); err != nil {
					b.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			if n := <-result; n != int64(b.N)*int64(size) {
				b.Fatalf("received %d bytes", n)
			}
		})
	}
}

// BenchmarkPipeRoundTrip measures a small request with no batching opportunity.
func BenchmarkPipeRoundTrip(b *testing.B) {
	r, w := pipe.New(pipe.WithSizeLimit(512 << 10))
	reply, echo := pipe.New(pipe.WithSizeLimit(512 << 10))
	defer w.Close()
	defer reply.Interrupt()
	go func() {
		defer echo.Close()
		for {
			mb, err := r.ReadMultiBuffer()
			if err != nil {
				return
			}
			if err := echo.WriteMultiBuffer(mb); err != nil {
				return
			}
		}
	}()
	x := buf.New()
	x.Extend(128)
	mb := buf.MultiBuffer{x}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.WriteMultiBuffer(mb); err != nil {
			b.Fatal(err)
		}
		var err error
		mb, err = reply.ReadMultiBuffer()
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	buf.ReleaseMulti(mb)
}
