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

func TestVolumeUUIDMismatchClassification(t *testing.T) {
	backendA := strings.Repeat("aa", 32)
	backendB := strings.Repeat("bb", 32)
	const oldUUID = "11111111-1111-4111-8111-111111111111"
	const newUUID = "22222222-2222-4222-8222-222222222222"

	store := &memBindingStore{values: map[string]string{}}
	orig := VolumeBinding{Version: 1, Backend: backendA, UUID: oldUUID, BlockSize: 4 << 20}
	if err := SaveVolumeBinding(store, orig); err != nil {
		t.Fatalf("save initial binding: %v", err)
	}

	// Same logical backend, new UUID (re-created/reformatted NAS).
	reformatted := VolumeBinding{Version: 1, Backend: backendA, UUID: newUUID, BlockSize: 4 << 20}
	err := SaveVolumeBinding(store, reformatted)
	if !errors.Is(err, ErrVolumeBinding) || !errors.Is(err, ErrVolumeUUIDMismatch) {
		t.Fatalf("reformatted NAS error = %v; want ErrVolumeUUIDMismatch wrapping ErrVolumeBinding", err)
	}
	var m *VolumeUUIDMismatchError
	if !errors.As(err, &m) || m.ExpectedUUID != oldUUID || m.ObservedUUID != newUUID {
		t.Fatalf("mismatch details = %+v, want saved=%s server=%s", m, oldUUID, newUUID)
	}

	// Different logical backend selector is NOT a UUID mismatch.
	otherBackend := VolumeBinding{Version: 1, Backend: backendB, UUID: newUUID, BlockSize: 4 << 20}
	err = SaveVolumeBinding(store, otherBackend)
	if !errors.Is(err, ErrVolumeBinding) || errors.Is(err, ErrVolumeUUIDMismatch) {
		t.Fatalf("changed backend error = %v; want ErrVolumeBinding only", err)
	}

	// Same UUID, different block size is NOT a UUID mismatch.
	diffBlock := VolumeBinding{Version: 1, Backend: backendA, UUID: oldUUID, BlockSize: 1 << 20}
	err = SaveVolumeBinding(store, diffBlock)
	if !errors.Is(err, ErrVolumeBinding) || errors.Is(err, ErrVolumeUUIDMismatch) {
		t.Fatalf("changed block size error = %v; want ErrVolumeBinding only", err)
	}

	// Corrupt saved binding is NOT a UUID mismatch.
	corrupt := &memBindingStore{values: map[string]string{volumeBindingKey: "{bad json"}}
	err = SaveVolumeBinding(corrupt, orig)
	if !errors.Is(err, ErrVolumeBinding) || errors.Is(err, ErrVolumeUUIDMismatch) {
		t.Fatalf("corrupt binding error = %v; want ErrVolumeBinding only", err)
	}
}

type testRedisErr string

func (e testRedisErr) Error() string { return string(e) }
func (e testRedisErr) RedisError()   {}

func TestClassifyVolumeErrorDistinguishesUUIDMismatchFromCorruptAndUnreachable(t *testing.T) {
	const savedUUID = "11111111-1111-4111-8111-111111111111"

	err := classifyVolumeErrorFor(testRedisErr("JM_CACHE_UUID_MISMATCH"), savedUUID)
	if !errors.Is(err, ErrVolumeUUIDMismatch) || !errors.Is(err, ErrVolumeBinding) {
		t.Fatalf("JM_CACHE_UUID_MISMATCH = %v", err)
	}
	var m *VolumeUUIDMismatchError
	if !errors.As(err, &m) || m.ExpectedUUID != savedUUID {
		t.Fatalf("mismatch error = %+v", m)
	}

	for _, raw := range []string{"JM_CACHE_FORMAT_INVALID", "JM_CACHE_VOLUME_MISMATCH"} {
		got := classifyVolumeErrorFor(testRedisErr(raw), savedUUID)
		if !errors.Is(got, ErrVolumeBinding) || errors.Is(got, ErrVolumeUUIDMismatch) {
			t.Fatalf("%s = %v; want ErrVolumeBinding without ErrVolumeUUIDMismatch", raw, got)
		}
	}

	transport := classifyVolumeErrorFor(context.DeadlineExceeded, savedUUID)
	if errors.Is(transport, ErrVolumeBinding) || errors.Is(transport, ErrVolumeUUIDMismatch) || !errors.Is(transport, context.DeadlineExceeded) {
		t.Fatalf("transport error = %v; want plain transport error", transport)
	}
}
