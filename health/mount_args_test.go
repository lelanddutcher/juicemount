package health

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// The whole command line of `juicefs mount`, as a stand-in juicefs receives it
// from the real launch. The engine helper gets its settings from the same
// functions, so a change made for the helper that also changes the mount of
// every user fails here. If a change of the mount is wanted, change the list.
func TestMountCommandLine(t *testing.T) {
	const (
		start  = "mount redis://mac@127.0.0.1:30179/1 MOUNT --no-usage-report --no-bgjob --max-deletes 0 --one-owner "
		far    = "--get-timeout 2m --put-timeout 3m --io-retries 3 --demand-first --no-read-compaction "
		meter  = "--get-timeout 3m --put-timeout 5m --io-retries 2 --demand-first --no-read-compaction "
		common = "--heartbeat 60s --max-uploads 4 --small-uploads "
		middle = " PLATFORM --max-readahead 1M --metrics 127.0.0.1:9568 --fast-statfs "
		names  = "--attr-cache 10s --entry-cache 60s --dir-entry-cache 60s --negative-entry-cache 5s "
		cache  = "--cache-dir CACHE --cache-size 102400 --free-space-ratio "
		fast   = start + "--buffer-size 4096 --prefetch 1 " + common + "2" + middle + names
	)
	disk := func(total, free int64) func() (int64, int64, error) {
		return func() (int64, int64, error) { return total, free, nil }
	}
	big := disk(1000*gib, 500*gib)
	for _, tc := range []struct {
		name     string
		class    netprofile.LinkClass
		disk     func() (total, free int64, err error)
		cfg      func(*FUSEConfig)
		env      map[string]string
		want     string
		measured bool
		floor    int64
	}{
		{name: "near", class: netprofile.ClassFast, disk: big, want: fast + cache + "0.030000", measured: true, floor: 30 * gib},
		{name: "medium", class: netprofile.ClassMedium, disk: big, measured: true, floor: 30 * gib,
			want: start + "--buffer-size 4096 --prefetch 1 --demand-first " + common + "2" + middle + names + cache + "0.030000"},
		{name: "far", class: netprofile.ClassSlow, disk: big, measured: true, floor: 30 * gib,
			want: start + "--buffer-size 512 --prefetch 1 " + far + common + "2" + middle + names + cache + "0.030000"},
		{name: "metered", class: netprofile.ClassMetered, disk: big, measured: true, floor: 30 * gib,
			want: start + "--buffer-size 256 --prefetch 0 " + meter + common + "1" + middle + names + cache + "0.030000"},
		// A mount runs here without a cache: juicefs takes a ratio over 1.
		{name: "small disk", class: netprofile.ClassFast, disk: disk(6*gib, 5*gib), want: fast + cache + "1.666667"},
		{name: "full disk", class: netprofile.ClassFast, disk: disk(1000*gib, 5*gib), want: fast + cache + "0.030000", measured: true, floor: 30 * gib},
		{name: "disk that cannot be measured", class: netprofile.ClassFast, want: fast + cache + "0.01",
			disk: func() (int64, int64, error) { return 0, 0, errors.New("no such disk") }},
		{name: "pinned set over the cache size", class: netprofile.ClassFast, disk: big, measured: true, floor: 30 * gib,
			cfg:  func(c *FUSEConfig) { c.PinnedBytes = 2000 * gib },
			want: fast + "--cache-dir CACHE --cache-size 1013760 --free-space-ratio 0.030000"},
		{name: "custom flags", class: netprofile.ClassFast, disk: big, measured: true, floor: 500 * gib,
			cfg: func(c *FUSEConfig) {
				c.FreeSpaceRatio, c.BucketOverride, c.FUSEMetricsAddr, c.OpenCacheTTL = "0.5", "http://nas:9000/b", "127.0.0.1:19568", "5s"
			},
			env: map[string]string{"JM_FUSE_VERBOSE": "1", "JM_JFS_BUFFER_MB": "64", "JM_FUSE_WRITEBACK": "1", "JM_WAN_MODE": "1",
				"JM_MAX_UPLOADS": "7", "JM_META_CACHE_SECS": "9"},
			want: "--verbose " + start + "--buffer-size 64 --prefetch 1 " + common + "2 PLATFORM --max-readahead 1M --metrics 127.0.0.1:19568 " +
				"--writeback --max-uploads 64 --fast-statfs --open-cache 5s --attr-cache 9 --entry-cache 9 --dir-entry-cache 9 --negative-entry-cache 9 " +
				"--max-uploads 7 --cache-dir CACHE --cache-size 102400 --free-space-ratio 0.5 --bucket http://nas:9000/b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("HOME", root)
			for _, k := range []string{"JM_FUSE_VERBOSE", "JM_JFS_BUFFER_MB", "JM_FUSE_WRITEBACK", "JM_WAN_MODE", "JM_MAX_UPLOADS",
				"JM_FAST_STATFS", "JM_OPEN_CACHE", "JM_META_CACHE_SECS", "JM_META_ATTR_CACHE", "JM_META_ENTRY_CACHE", "JM_META_DIR_ENTRY_CACHE",
				"JM_META_NEGATIVE_CACHE", "JM_JFS_DEMAND_FIRST", "JM_JFS_MAX_READAHEAD", "JM_JFS_OBJECT_TIMEOUTS", "JM_JFS_SMALL_UPLOADS"} {
				t.Setenv(k, tc.env[k])
			}
			diskTotalBytes = func(string) (int64, error) { total, _, err := tc.disk(); return total, err }
			diskFreeBytes = func(string) (int64, error) { _, free, err := tc.disk(); return free, err }
			netprofile.Default().ForceClass(&tc.class)
			t.Cleanup(func() {
				diskTotalBytes, diskFreeBytes = volumeTotalBytes, volumeFreeBytes
				netprofile.Default().ForceClass(nil)
				pin.SetCachePolicy(0, 0, "", 0, false)
			})
			argv, bin := filepath.Join(root, "argv"), filepath.Join(root, "juicefs")
			if err := os.WriteFile(bin, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > '"+argv+"'\nexit 7\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			cfg := FUSEConfig{JuiceFSBin: bin, MountPoint: filepath.Join(root, "fuse"), RedisURL: "redis://mac:secret@127.0.0.1:30179/1",
				CacheSize: "102400", CacheDir: filepath.Join(root, "cache"), FreeSpaceRatio: "0.01"}
			if tc.cfg != nil {
				tc.cfg(&cfg)
			}
			fm := NewFUSEManager(cfg)
			fm.observeMount = testEmptyFUSESnapshot
			fm.custodyPreflight = func() error { return nil }
			receipt, err := fm.MountWithReceipt()
			if receipt == nil {
				t.Fatalf("the mount was not started: %v", err)
			}
			select {
			case <-receipt.waitDone:
			case <-time.After(20 * time.Second):
				t.Fatal("the stand-in juicefs did not exit")
			}
			_ = receipt.Rollback()
			b, err := os.ReadFile(argv)
			if err != nil {
				t.Fatal(err)
			}
			want := strings.NewReplacer("MOUNT", cfg.MountPoint, "CACHE", cfg.CacheDir, "PLATFORM", strings.Join(juiceFSMountPlatformOptions(runtime.GOOS), " ")).Replace(tc.want)
			if got := strings.Fields(string(b)); !slices.Equal(got, strings.Fields(want)) {
				t.Errorf("juicefs got\n%s\nwant\n%s", strings.Join(got, " "), strings.Join(strings.Fields(want), " "))
			}
			// What the pins and the write spool learn once the mount is up.
			if d := fm.cacheFloorBytes - tc.floor; fm.cachePolicyMeasured != tc.measured || d < -gib/100 || d > gib/100 {
				t.Errorf("the mount kept measured=%v floor=%d, want %v %d", fm.cachePolicyMeasured, fm.cacheFloorBytes, tc.measured, tc.floor)
			}
		})
	}
	if got := strings.Join(juiceFSMountPlatformOptions("darwin"), " "); got != "--enable-xattr -o nobrowse,native_xattr,daemon_timeout=900" {
		t.Errorf("options of the Mac mount: %s", got)
	}
}

// Pins wait while the size of the cache disk is unknown.
func TestUnmeasuredCachePolicyStaysUnknown(t *testing.T) {
	dir := t.TempDir()
	path, _, device := cacheVolumeLocation(dir)
	t.Cleanup(func() { pin.SetCachePolicy(0, 0, "", 0, false) })
	for _, measured := range []bool{true, false} {
		pol := volumeCachePolicy{path: path, device: device, floorBytes: gib, measured: measured}
		if known := pol.publish("1024"); known != measured {
			t.Errorf("measured %v: publish = %v", measured, known)
		}
		if v := pin.ComputeCapacity(nil, ""); v.PolicyKnown != measured {
			t.Errorf("measured %v: the pins see PolicyKnown = %v", measured, v.PolicyKnown)
		}
	}
}
