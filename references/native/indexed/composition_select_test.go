package indexed

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"testing"
	"time"
)

func TestCompositionConstructorSelection(t *testing.T) {
	for _, a := range []Protocol{V1, V2} {
		for _, l := range []postgres.LockingProtocol{postgres.LegacyLocking, postgres.PrelockV1Locking} {
			for _, strategy := range []Strategy{Pairwise, Indexed} {
				c := config()
				c.Protocol = a
				c.Strategy = strategy
				s, e := NewWithExecutor(&postgres.DB{}, c, l)
				if e != nil {
					t.Fatal(e)
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				e = s.Shutdown(ctx)
				cancel()
				if e != nil {
					t.Fatal(e)
				}
			}
		}
	}
	if _, e := NewWithExecutor(nil, config(), postgres.PrelockV1Locking); e == nil {
		t.Fatal("nil database accepted")
	}
	if _, e := NewWithExecutor(&postgres.DB{}, config(), "unknown"); e == nil {
		t.Fatal("unknown locking accepted")
	}
}
