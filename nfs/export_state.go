package nfs

// THE EXPORT AFTER A CRASH.
//
// Every NFS handle carries the number of its export (export_identity.go), and a
// start used to make a new one. That is right after an orderly stop, which
// takes the mount away first. After a crash of the service the kernel still
// has the mount, with open files and bytes it has not sent yet, and macOS
// starts the service again within seconds: with a new export every one of
// those handles was stale, and each program got an error.
//
// So the export is kept in a file beside the database while the service runs.
// The stop of the handler removes it. A start in the same boot of the machine
// that finds the file, for the same volume, asks its caller whether the mount of
// that export is still there and stays (Config.ExportMounted), and only then
// uses the export again. A start that does not know makes a new one: a save that
// waits for a client that is gone would wait for ever. A new boot never uses it:
// no mount outlives the machine. The write verifier is new at each start, so the
// client sends again what no COMMIT covered.
//
// On a Mac the app takes the old mount away after a crash (the helper that owns
// it, or the service at its start), so there the answer is no.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

const (
	exportStateName = "nfs-export.json"
	handleLogName   = "nfs-handles.log"
	resendLogName   = "nfs-requests.log"
)

type exportState struct {
	Generation string `json:"generation"`
	Boot       string `json:"boot"`
	Name       string `json:"name"`
	Volume     string `json:"volume"`
}

// exportRun is what a start knows about itself and the run before.
type exportRun struct {
	name    string                       // the display name of the volume
	volume  string                       // see ExportVolume
	mounted func(exportPath string) bool // nil: not known
}

// ExportVolume names the volume behind a metadata address without its password:
// the same volume name on another server is another volume.
func ExportVolume(metaURL string) string {
	u, err := url.Parse(metaURL)
	if err != nil || u.Host == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(u.Host + u.Path))
	return hex.EncodeToString(sum[:8])
}

// keepExportEnabled: JM_KEEP_EXPORT=0 gives every start a new export, as before.
func keepExportEnabled() bool { return os.Getenv("JM_KEEP_EXPORT") != "0" }

// loadOrMintExport returns the export of the run before if that run did not
// stop and its mount is still there (kept), else a new one. It writes the file
// for the next start. died: the run before ended in this boot without a stop.
func loadOrMintExport(dir string, run exportRun, entropy io.Reader) (identity exportIdentity, kept, died bool) {
	name := sanitizeExportName(run.name)
	boot := bootID()
	file := filepath.Join(dir, exportStateName)
	if raw, err := os.ReadFile(file); err == nil {
		var st exportState
		var generation []byte
		if json.Unmarshal(raw, &st) == nil {
			generation, _ = hex.DecodeString(st.Generation)
		}
		if len(generation) == exportGenerationSize && st.Boot == hex.EncodeToString(boot[:]) && st.Volume == run.volume {
			died = true
			copy(identity.generation[:], generation)
			identity.displayName = name
			if st.Name == name && identity.validate() == nil && run.mounted != nil && run.mounted(identity.path()) {
				jmlog.Info("the service did not stop the last time, and its mount is still there: the same NFS export again, so open files go on")
				return identity, true, true
			}
			jmlog.Info("the service did not stop the last time, and its mount is gone: a new NFS export")
		}
	}
	identity = newExportIdentityWithName(entropy, run.name)
	if identity.validate() != nil {
		return identity, false, died
	}
	raw, _ := json.Marshal(exportState{Generation: hex.EncodeToString(identity.generation[:]), Boot: hex.EncodeToString(boot[:]), Name: name, Volume: run.volume})
	tmp := file + ".new"
	if err := os.WriteFile(tmp, raw, 0o600); err == nil {
		err = os.Rename(tmp, file)
		if err != nil {
			_ = os.Remove(tmp)
		}
	}
	return identity, false, died
}

// endExport: the handler stopped in order. The next start makes a new export.
func (h *JuiceMountHandler) endExport() {
	if h.exportStateDir == "" {
		return
	}
	_ = os.Remove(filepath.Join(h.exportStateDir, exportStateName))
	h.store.CloseHandleLog()
	h.resends.Close()
}

// ExportStateDirFor is the folder for the export of the database at dbPath: the
// database's own folder. "" for a database in memory.
func ExportStateDirFor(dbPath string) string {
	if dbPath == "" || dbPath == ":memory:" {
		return ""
	}
	return filepath.Dir(dbPath)
}

func handleLogPath(dir string) string { return filepath.Join(dir, handleLogName) }
func resendLogPath(dir string) string { return filepath.Join(dir, resendLogName) }
