package util

import (
	"fmt"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
)

// memcpy is the call under test; the tests only know the (dest, src, length) contract.
func memcpy(dest, src unsafe.Pointer, length int32) {
	Memcpy(uintptr(dest), uintptr(src), length)
}

func sequence(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251 + 1)
	}
	return b
}

func TestMemcpyRoundTrip(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 1, 3, 4, 7, 8, 9, 63, 64, 1000, 4096} {
		n := n // go.mod is go 1.20: the loop variable is shared
		t.Run(fmt.Sprintf("len=%d", n), func(t *testing.T) {
			t.Parallel()
			src := sequence(n + 2)
			dst := make([]byte, n+2)
			// Guard bytes on both sides must stay untouched.
			memcpy(unsafe.Pointer(&dst[1]), unsafe.Pointer(&src[1]), int32(n))
			want := make([]byte, n+2)
			copy(want[1:], src[1:n+1])
			assert.Equal(t, want, dst)
		})
	}
}

// Java's UnsafeBuffer.putBytes is Unsafe.copyMemory, which has memmove semantics: an overlapping copy behaves as if
// the source were copied aside first. The result must therefore equal Go's copy.
func TestMemcpyOverlapEqualsCopy(t *testing.T) {
	t.Parallel()
	for _, n := range []int{1, 7, 8, 16, 17, 100, 1000} {
		n := n
		for _, shift := range []int{1, 3, 8, 9} {
			n, shift := n, shift
			t.Run(fmt.Sprintf("len=%d/shift=%d", n, shift), func(t *testing.T) {
				t.Parallel()
				for _, destAfterSrc := range []bool{true, false} {
					got := sequence(n + shift)
					want := sequence(n + shift)
					if destAfterSrc {
						copy(want[shift:], want[:n])
						memcpy(unsafe.Pointer(&got[shift]), unsafe.Pointer(&got[0]), int32(n))
					} else {
						copy(want[:n], want[shift:])
						memcpy(unsafe.Pointer(&got[0]), unsafe.Pointer(&got[shift]), int32(n))
					}
					assert.Equal(t, want, got, "destAfterSrc=%v", destAfterSrc)
				}
			})
		}
	}
}

func memPrint(p unsafe.Pointer, n int) string { return MemPrint(uintptr(p), n) }

func TestMemPrint(t *testing.T) {
	t.Parallel()
	b := []byte{0x00, 0x0a, 0x7f}
	assert.Equal(t, "00 0a 7f ", memPrint(unsafe.Pointer(&b[0]), len(b)))
	assert.Equal(t, "", memPrint(unsafe.Pointer(&b[0]), 0))
}
