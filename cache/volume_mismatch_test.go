package cache

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type memBindingStore struct{ values map[string]string }

func (s *memBindingStore) GetMeta(k string) (string, bool, error) {
	v, ok := s.values[k]
	return v, ok, nil
}
func (s *memBindingStore) SetMeta(k, v string) error { s.values[k] = v; return nil }

type testRedisErr string

func (e testRedisErr) Error() string { return string(e) }
func (e testRedisErr) RedisError()   {}

func TestVolumeUUIDMismatchClassification(t *testing.T) {
	a, b := strings.Repeat("aa", 32), strings.Repeat("bb", 32)
	const oldUUID, newUUID = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	store := &memBindingStore{values: map[string]string{}}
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
		{"changed_backend", store, VolumeBinding{Version: 1, Backend: b, UUID: newUUID, BlockSize: 4 << 20}},
		{"changed_block", store, VolumeBinding{Version: 1, Backend: a, UUID: oldUUID, BlockSize: 1 << 20}},
		{"corrupt_saved", &memBindingStore{values: map[string]string{volumeBindingKey: "{bad"}}, orig},
	} {
		if got := SaveVolumeBinding(tc.s, tc.bind); !errors.Is(got, ErrVolumeBinding) || errors.Is(got, ErrVolumeUUIDMismatch) {
			t.Fatalf("%s = %v; want ErrVolumeBinding only", tc.name, got)
		}
	}
}

func TestClassifyVolumeErrorDistinguishesUUIDMismatchFromCorruptAndUnreachable(t *testing.T) {
	const savedUUID = "11111111-1111-4111-8111-111111111111"
	err := classifyVolumeErrorFor(testRedisErr("JM_CACHE_UUID_MISMATCH"), savedUUID)
	var m *VolumeUUIDMismatchError
	if !errors.Is(err, ErrVolumeUUIDMismatch) || !errors.Is(err, ErrVolumeBinding) || !errors.As(err, &m) || m.ExpectedUUID != savedUUID {
		t.Fatalf("JM_CACHE_UUID_MISMATCH = %v (%+v)", err, m)
	}
	for _, raw := range []string{"JM_CACHE_FORMAT_INVALID", "JM_CACHE_VOLUME_MISMATCH"} {
		if got := classifyVolumeErrorFor(testRedisErr(raw), savedUUID); !errors.Is(got, ErrVolumeBinding) || errors.Is(got, ErrVolumeUUIDMismatch) {
			t.Fatalf("%s = %v", raw, got)
		}
	}
	if got := classifyVolumeErrorFor(context.DeadlineExceeded, savedUUID); errors.Is(got, ErrVolumeBinding) || !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("transport = %v", got)
	}
}
