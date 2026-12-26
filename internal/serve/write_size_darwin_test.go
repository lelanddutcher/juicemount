package serve

import (
	"os/exec"
	"regexp"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

// Our count of the clusters is the one of netstat, on the real kernel.
func TestClustersInUseIsWhatNetstatSays(t *testing.T) {
	for try := 1; ; try++ {
		stat, err := unix.SysctlRaw("kern.ipc.mb_stat")
		if err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("/usr/sbin/netstat", "-m").Output()
		if err != nil {
			t.Fatal(err)
		}
		m := regexp.MustCompile(`(\d+)/(\d+) mbuf 16KB clusters in use`).FindSubmatch(out)
		if m == nil {
			t.Fatalf("netstat -m has no line for them:\n%s", out)
		}
		want, _ := strconv.Atoi(string(m[1]))
		got := int(clustersInUse(stat) / clusterSize)
		if diff := got - want; diff >= -8 && diff <= 8 { // other programs use the network meanwhile
			t.Logf("%d of %s in use", got, m[2])
			return
		}
		if try == 5 {
			t.Fatalf("%d in use, netstat says %d", got, want)
		}
	}
}
