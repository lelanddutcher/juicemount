package manager

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestMetaBackupProbeLiveObjectStore lists a real S3/MinIO bucket. It runs
// only when JM_LIVE_BUCKET_URL (path style, http://host:9000/zpool),
// JM_LIVE_VOL, JM_LIVE_AK and JM_LIVE_SK are set (server/RESTORE.md drill).
func TestMetaBackupProbeLiveObjectStore(t *testing.T) {
	bucket, vol := os.Getenv("JM_LIVE_BUCKET_URL"), os.Getenv("JM_LIVE_VOL")
	ak, sk := os.Getenv("JM_LIVE_AK"), os.Getenv("JM_LIVE_SK")
	if bucket == "" || vol == "" || ak == "" || sk == "" {
		t.Skip("set JM_LIVE_BUCKET_URL, JM_LIVE_VOL, JM_LIVE_AK, JM_LIVE_SK to run against a real object store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := metaBackupProbe(bucket, vol, ak, sk, time.Now)(ctx)
	t.Logf("live probe: %+v", got)
	if got.Status != metaBackupOK {
		t.Fatalf("want a fresh dump, got %+v", got)
	}
	bad := metaBackupProbe(bucket, vol, ak, "wrong-secret-wrong-secret", time.Now)(ctx)
	if bad.Status != metaBackupUnknown {
		t.Fatalf("a wrong key must read unknown, got %+v", bad)
	}
	t.Logf("wrong key: %+v", bad)
}
