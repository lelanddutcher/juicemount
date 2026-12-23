package health

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

var allLinkClasses = []netprofile.LinkClass{netprofile.ClassFast, netprofile.ClassMedium, netprofile.ClassSlow, netprofile.ClassMetered}

// settingsForTest builds the arguments of a mount and of a helper for one
// link class from one configuration.
func settingsForTest(t *testing.T, class netprofile.LinkClass, goos string) (mount, helper []string) {
	t.Helper()
	p := netprofile.New()
	p.ForceClass(&class)
	cfg := FUSEConfig{RedisURL: "redis://mac:secret@nas.example:6379/1", MountPoint: "/m/fuse", CacheDir: "/Users/x/Library/Application Support/JM",
		CacheSize: "4096", FreeSpaceRatio: "0.031003", BucketOverride: "http://nas.example:9000/b", OpenCacheTTL: "5s"}
	jfp, linkArgs := p.JuiceFS(), desktopJuiceFSLinkArgs(p)
	mount, _ = juiceFSMountArgs(cfg, jfp, linkArgs, p.ReadPolicyClass(), goos)
	helper, err := enginehost.DirectArgs(enginehost.Config{Bin: "/x/juicefs", Args: []string{"jm-engine", "redis://mac@nas.example:6379/1"},
		Prepare: func(c *enginehost.Config) (func(), error) {
			return nil, applyDirectHelperSettings(c, cfg, jfp, linkArgs, p.ReadPolicyClass())
		}})
	if err != nil {
		t.Fatalf("%s: the helper refuses a mount setting: %v", class, err)
	}
	return mount, helper
}

// settingMap reads "--a", "--a b" and "--a=b". The last value of a name counts,
// as it does for juicefs.
func settingMap(args []string) map[string]string {
	out := map[string]string{}
	for _, s := range parseJuiceFSSettings(args) {
		if name, v, ok := strings.Cut(s.name, "="); ok {
			s.name, s.value = name, v
		}
		out[s.name] = s.value
	}
	return out
}

// The helper without a macFUSE mount gets every setting of the mount, with the
// same value, on every link class. What it does not get is in mountOnlySettings
// with a reason. A new mount setting that neither reaches the helper nor stands
// on that list fails here.
func TestDirectHelperGetsEveryMountSetting(t *testing.T) {
	helperOnly := map[string]bool{"--jm-direct": true, "--no-agent": true}
	used := map[string]bool{}
	for _, env := range []map[string]string{
		{},
		{"JM_FUSE_VERBOSE": "1", "JM_WAN_MODE": "1", "JM_MAX_UPLOADS": "9", "JM_JFS_BUFFER_MB": "64", "JM_FUSE_WRITEBACK": "1"},
		{"JM_JFS_DEMAND_FIRST": "0", "JM_JFS_OBJECT_TIMEOUTS": "0", "JM_FAST_STATFS": "0", "JM_JFS_MAX_READAHEAD": "0", "JM_JFS_SMALL_UPLOADS": "0"},
	} {
		for k, v := range env {
			t.Setenv(k, v)
		}
		for _, class := range allLinkClasses {
			for _, goos := range []string{"darwin", "linux"} {
				margs, hargs := settingsForTest(t, class, goos)
				mount, helper := settingMap(margs), settingMap(hargs)
				var diff []string
				for name, v := range mount {
					h, has := helper[name]
					if mountOnlySettings[name] != "" {
						used[name] = true
						if has {
							diff = append(diff, name+" is mount-only and reached the helper")
						}
					} else if !has || h != v {
						diff = append(diff, fmt.Sprintf("%s: mount %q, helper %q (present %v)", name, v, h, has))
					}
				}
				for name := range helper {
					if _, has := mount[name]; !has && !helperOnly[name] {
						diff = append(diff, name+": only the helper has it")
					}
				}
				sort.Strings(diff)
				if len(diff) > 0 {
					t.Errorf("%s on %s, env %v:\n%s", class, goos, env, strings.Join(diff, "\n"))
				}
				// The Mac does no server work: no clean-up, no metadata backup.
				if _, ok := helper["--no-bgjob"]; !ok || helper["--max-deletes"] != "0" {
					t.Errorf("%s: the helper does background work: %v", class, hargs)
				}
				if joined := strings.Join(hargs, " "); strings.Contains(joined, "secret") {
					t.Errorf("the password is in the helper's arguments: %s", joined)
				}
			}
		}
		for k := range env {
			t.Setenv(k, "")
		}
	}
	for name := range mountOnlySettings {
		if !used[name] {
			t.Errorf("%s is on the mount-only list, but no mount has it", name)
		}
	}
	// Reading a file never makes this Mac compact it away from the NAS.
	if _, hargs := settingsForTest(t, netprofile.ClassSlow, "darwin"); !slices.Contains(hargs, "--no-read-compaction") {
		t.Errorf("slow link: the helper compacts on read: %v", hargs)
	}
}

// Each start of the helper sizes the cache for the pinned set of that moment by
// the rules of a mount, and makes the policy known only when the helper answered.
func TestDirectHelperLaunchSizesCacheForPins(t *testing.T) {
	dir := t.TempDir()
	total, err := volumeTotalBytes(dir)
	free, freeErr := volumeFreeBytes(dir)
	if err != nil || freeErr != nil || total < 30<<30 {
		t.Skipf("needs a disk of 30 GiB: %d %v %v", total, err, freeErr)
	}
	t.Cleanup(func() { pin.SetCachePolicy(0, 0, "", 0, false) })
	pinned := int64(0)
	prepare := DirectHelperLaunch(func() FUSEConfig {
		return FUSEConfig{RedisURL: "redis://127.0.0.1:1/1", CacheDir: dir, CacheSize: "1000", FreeSpaceRatio: "0.01", PinnedBytes: pinned}
	})
	for _, tc := range []struct{ pinnedMiB int64 }{{0}, {1200}} { // the second: 20 % more than the cache
		pinned = tc.pinnedMiB << 20
		mount := FUSEConfig{CacheDir: dir, CacheSize: "1000", FreeSpaceRatio: "0.01", PinnedBytes: pinned}
		resolveVolumeCachePolicy(&mount)
		var c enginehost.Config
		admitted, err := prepare(&c)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(c.CacheSizeMB); got != mount.CacheSize {
			t.Fatalf("pinned %d MiB: helper cache %s, mount cache %s", tc.pinnedMiB, got, mount.CacheSize)
		}
		if int64(c.CacheSizeMB) <= tc.pinnedMiB {
			t.Fatalf("pinned %d MiB do not fit a cache of %d MiB", tc.pinnedMiB, c.CacheSizeMB)
		}
		if v := pin.ComputeCapacity(nil, ""); v.PolicyKnown {
			t.Fatal("the cache policy is known before the helper answered")
		}
		admitted()
		if v := pin.ComputeCapacity(nil, ""); !v.PolicyKnown || v.CacheBudgetBytes != int64(c.CacheSizeMB)<<20 {
			t.Fatalf("after the start: policy known %v, budget %d MiB (free %d GiB)", v.PolicyKnown, v.CacheBudgetBytes>>20, free>>30)
		}
	}
}
