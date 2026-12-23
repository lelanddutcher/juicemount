package main

import "testing"

// At direct an owner that names a mount is refused; at every other level an
// owner without one is.
func TestOwnerClaimFitsEngineLevel(t *testing.T) {
	mount := volumeOwnerReceipt{MountPath: "/m", RedisURL: "redis://x/1", JuiceFSBin: "/j", MetricsAddr: "127.0.0.1:1"}
	bare := mount
	bare.MountPath, bare.MetricsAddr = "", ""
	noRedis, noBin := bare, bare
	noRedis.RedisURL, noBin.JuiceFSBin = "", ""
	for _, tc := range []struct {
		level string
		claim volumeOwnerReceipt
		ok    bool
	}{
		{"direct", bare, true}, {"direct", mount, false}, {"direct", noRedis, false}, {"direct", noBin, false},
		{"", mount, true}, {"", bare, false}, {"shadow", mount, true}, {"shadow", bare, false},
	} {
		if err := checkOwnerClaim(tc.level, tc.claim); (err == nil) != tc.ok {
			t.Errorf("level %q, claim %+v: %v", tc.level, tc.claim, err)
		}
	}
}
