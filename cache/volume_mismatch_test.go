package cache

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type memBindingStore map[string]string

func (s memBindingStore) GetMeta(k string) (string, bool, error) { v, ok := s[k]; return v, ok, nil }
func (s memBindingStore) SetMeta(k, v string) error              { s[k] = v; return nil }

type testRedisErr string

func (e testRedisErr) Error() string { return string(e) }
func (e testRedisErr) RedisError()   {}

func TestVolumeUUIDMismatchClassification(t *testing.T) {
	a, b := strings.Repeat("aa", 32), strings.Repeat("bb", 32)
	const oldUUID, newUUID = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	store := memBindingStore{}
	orig := VolumeBinding{Version: 1, Backend: a, UUID: oldUUID, BlockSize: 4 << 20}
	if err := SaveVolumeBinding(store, orig); err != nil {
		t.Fatal(err)
	}
	err := SaveVolumeBinding(store, VolumeBinding{Version: 1, Backend: a, UUID: newUUID, BlockSize: 4 << 20})
	var m *VolumeUUIDMismatchError
	if !errors.Is(err, ErrVolumeBinding) || !errors.Is(err, ErrVolumeUUIDMismatch) || !errors.As(err, &m) || m.ExpectedUUID != oldUUID || m.ObservedUUID != newUUID {
		t.Fatalf("reformatted NAS = %v (%+v)", err, m)
	}
	for _, tc := range []struct {
		name string
		s    BindingStore
		bind VolumeBinding
	}{
		{"backend", store, VolumeBinding{Version: 1, Backend: b, UUID: newUUID, BlockSize: 4 << 20}},
		{"block", store, VolumeBinding{Version: 1, Backend: a, UUID: oldUUID, BlockSize: 1 << 20}},
		{"corrupt", memBindingStore{volumeBindingKey: "{bad"}, orig},
	} {
		if got := SaveVolumeBinding(tc.s, tc.bind); !errors.Is(got, ErrVolumeBinding) || errors.Is(got, ErrVolumeUUIDMismatch) {
			t.Fatalf("%s = %v", tc.name, got)
		}
	}
	got := classifyVolumeErrorFor(testRedisErr("JM_CACHE_UUID_MISMATCH"), oldUUID)
	if !errors.Is(got, ErrVolumeUUIDMismatch) || !errors.Is(got, ErrVolumeBinding) || !errors.As(got, &m) || m.ExpectedUUID != oldUUID {
		t.Fatalf("JM_CACHE_UUID_MISMATCH = %v (%+v)", got, m)
	}
	for _, raw := range []string{"JM_CACHE_FORMAT_INVALID", "JM_CACHE_VOLUME_MISMATCH"} {
		if g := classifyVolumeErrorFor(testRedisErr(raw), oldUUID); !errors.Is(g, ErrVolumeBinding) || errors.Is(g, ErrVolumeUUIDMismatch) {
			t.Fatalf("%s = %v", raw, g)
		}
	}
	if g := classifyVolumeErrorFor(context.DeadlineExceeded, oldUUID); errors.Is(g, ErrVolumeBinding) || !errors.Is(g, context.DeadlineExceeded) {
		t.Fatalf("transport = %v", g)
	}
}
