package nfs

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// A read that finds no place at the helper was never sent: it tries again, for
// as long as it has time, and never ends in an error of the file.
func TestAReadWaitsWhenFreeOfPlaces(t *testing.T) {
	full := fmt.Errorf("engine open: %w", enginehost.ErrNoPlace)
	for _, tc := range []struct {
		name  string
		busy  int // tries without a place
		then  error
		after time.Duration // the caller's time; 0: none
		want  error
	}{
		{"free at once", 0, nil, 0, nil},
		{"free later", 40, nil, 0, nil},
		{"an answer ends it", 3, syscall.ENOENT, 0, syscall.ENOENT},
		{"a plain busy is an answer", 0, syscall.EBUSY, 0, syscall.EBUSY},
		{"the caller has no more time", 1 << 30, nil, 100 * time.Millisecond, context.DeadlineExceeded},
		{"never free", 1 << 30, nil, 0, errFUSETimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tc.after > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.after)
					defer cancel()
				}
				tries, began := 0, time.Now()
				_, err := readWhenFree(ctx, func() (int, error) {
					if tries++; tries <= tc.busy {
						return 0, full
					}
					return 1, tc.then
				})
				if !errors.Is(err, tc.want) || tc.want == nil && err != nil {
					t.Fatalf("%v, want %v", err, tc.want)
				}
				if took := time.Since(began); took > readPlaceLimit || tc.busy == 0 && took != 0 {
					t.Fatalf("took %s", took)
				}
			})
		})
	}
}
