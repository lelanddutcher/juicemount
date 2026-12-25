package procid

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

// The kernel's own answers, for a real process: it runs, it has ended but its
// parent has not asked yet, it is gone.
func TestTheKernelsAnswers(t *testing.T) {
	if me := Of(os.Getpid()); me.Start == 0 || me.Gone() {
		t.Fatalf("this process: %+v gone=%v", me, me.Gone())
	}
	cmd := exec.Command("/bin/sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	id := Of(cmd.Process.Pid)
	if id.Start == 0 || id.Gone() {
		t.Fatalf("a running child: %+v", id)
	}
	if other := (ID{PID: id.PID, Start: id.Start - 1}); !other.Gone() {
		t.Fatal("an earlier process with this number counts as alive")
	}
	_ = cmd.Process.Kill()
	for end := time.Now().Add(5 * time.Second); !id.Gone(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("a killed child counts as alive")
		}
	}
	_ = cmd.Wait()
	if !id.Gone() || Of(id.PID) == id {
		t.Fatal("a child that is gone counts as alive")
	}
}
