package mounttable

import "testing"

func TestListsExport(t *testing.T) {
	linux := "proc on /proc type proc (rw)\n127.0.0.1:/jm-00aa/zpool on /vol type nfs (rw,vers=3)\n"
	mac := "/dev/disk3s1 on / (apfs)\n127.0.0.1:/jm-00aa/zpool on /Volumes/zpool (nfs, nodev, nosuid)\n"
	for _, table := range []string{linux, mac} {
		if !listsExport(table, "/jm-00aa/zpool") {
			t.Errorf("the export is not found in %q", table)
		}
		for _, other := range []string{"", "/jm-00ab/zpool", "/jm-00aa", "zpool"} {
			if listsExport(table, other) {
				t.Errorf("%q is found in %q", other, table)
			}
		}
	}
}
