package transport

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Vishwa173/Atlas/internal/kv"
	pb "github.com/Vishwa173/Atlas/proto"
)

func TestErrorCodesRoundTrip(t *testing.T) {
	for _, want := range []error{nil, kv.ErrWrongLeader, kv.ErrTimeout, kv.ErrNoKey, kv.ErrReservedKey} {
		code, err := toCode(want)
		if err != nil {
			t.Fatalf("toCode(%v) returned a gRPC error: %v", want, err)
		}
		if got := fromCode(code); !errors.Is(got, want) && got != want {
			t.Fatalf("%v → %v → %v", want, code, got)
		}
	}
	if _, err := toCode(kv.ErrStopped); status.Code(err) != codes.Unavailable {
		t.Fatalf("toCode(ErrStopped) = %v, want Unavailable", err)
	}
	if err := fromCode(pb.Err(99)); err == nil {
		t.Fatal("unknown code accepted")
	}
}
