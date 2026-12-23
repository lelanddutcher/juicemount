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
// A start in the same boot of the machine that finds the file uses the export
// again; the stop of the handler removes it. A new boot never uses it: no mount
// outlives the machine. The write verifier is new at each start, so the client
// sends again what no COMMIT covered.

import (
	"encoding/hex"
	"encoding/json"
	"io"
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
}

// keepExportEnabled: JM_KEEP_EXPORT=0 gives every start a new export, as before.
func keepExportEnabled() bool { return os.Getenv("JM_KEEP_EXPORT") != "0" }

// loadOrMintExport returns the export of the run before if that run did not
// stop (kept), else a new one. It writes the file for the next start.
func loadOrMintExport(dir, displayName string, entropy io.Reader) (identity exportIdentity, kept bool) {
	name := sanitizeExportName(displayName)
	boot := bootID()
	file := filepath.Join(dir, exportStateName)
	if raw, err := os.ReadFile(file); err == nil {
		var st exportState
		generation, _ := hex.DecodeString(st.Generation)
		if json.Unmarshal(raw, &st) == nil {
			generation, _ = hex.DecodeString(st.Generation)
		}
		if len(generation) == exportGenerationSize && st.Boot == hex.EncodeToString(boot[:]) && st.Name == name {
			copy(identity.generation[:], generation)
			identity.displayName = name
			if identity.validate() == nil {
				jmlog.Info("the service did not stop the last time: the same NFS export again, so open files go on")
				return identity, true
			}
		}
	}
	identity = newExportIdentityWithName(entropy, displayName)
	if identity.validate() != nil {
		return identity, false
	}
	raw, _ := json.Marshal(exportState{Generation: hex.EncodeToString(identity.generation[:]), Boot: hex.EncodeToString(boot[:]), Name: name})
	tmp := file + ".new"
	if err := os.WriteFile(tmp, raw, 0o600); err == nil {
		err = os.Rename(tmp, file)
		if err != nil {
			_ = os.Remove(tmp)
		}
	}
	return identity, false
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
