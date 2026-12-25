//go:build unix

package nfs

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// Somebody ejects the volume while this service stands still. The Mac's client
// sends the goodbye over a connection of its own, gets no answer and closes it.
// The goodbye waits in the socket, and the service hears it when it goes on.
func TestAGoodbyeWaitsWhileTheServiceStandsStill(t *testing.T) {
	if os.Getenv("JM_TEST_GOODBYE_SERVICE") == "1" {
		h := NewHandler(nil, "")
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		h.SetOnUnmounted(func() { fmt.Println("GOODBYE") })
		go func() { _ = nfslib.NewManagedServer(h).Serve(listener) }()
		fmt.Println("SERVES", listener.Addr(), h.ExportPath())
		_, _ = io.Copy(io.Discard, os.Stdin) // until the test ends
		os.Exit(0)
	}
	service := exec.Command(os.Args[0], "-test.run=^TestAGoodbyeWaitsWhileTheServiceStandsStill$")
	service.Env = append(os.Environ(), "JM_TEST_GOODBYE_SERVICE=1")
	stdin, err := service.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := service.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = service.Process.Kill(); _ = service.Wait() }()
	said := make(chan string, 16)
	go func() {
		for lines := bufio.NewScanner(stdout); lines.Scan(); {
			if text := lines.Text(); strings.HasPrefix(text, "SERVES ") || text == "GOODBYE" {
				said <- text
			}
		}
	}()
	next := func(limit time.Duration) string {
		select {
		case text := <-said:
			return text
		case <-time.After(limit):
			return ""
		}
	}
	serves := strings.SplitN(next(30*time.Second), " ", 3)
	if len(serves) != 3 {
		t.Fatalf("the service did not start: %q", serves)
	}
	if err := service.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", serves[1], 4*time.Second)
	if err != nil {
		t.Fatalf("no connection to a service that stands still: %v", err)
	}
	if _, err := conn.Write(exportRequest(t, 100005, 3, []byte(serves[2]))); err != nil {
		t.Fatal(err)
	}
	if heard := next(500 * time.Millisecond); heard != "" {
		t.Fatalf("a service that stands still said %q", heard)
	}
	conn.Close()
	start := time.Now()
	if err := service.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	if next(10*time.Second) != "GOODBYE" {
		t.Fatal("the goodbye is lost")
	}
	t.Logf("heard %s after the service went on", time.Since(start).Round(time.Millisecond))
}
