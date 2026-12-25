//go:build !serviceclient

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// What JuiceMount 0.5.2 does with the records that it finds at its first Start:
// copied from tag v0.5.2, bridge/serving_desired.go (readServingDesired,
// readServingDesiredRecord, validateRetiredServingRecord), serving_recovery.go
// (priorServingNFSRetiredAcrossBoots with acceptPriorBoot false),
// volume_owner_retirement.go (createOwnerIntent) and
// internal/mountbroker/creation.go (CreateBound). Never change it with our own
// code: that version is released.

type desired052 struct {
	Version   int                 `json:"version"`
	Build     string              `json:"build"`
	Root      string              `json:"root"`
	Revision  uint64              `json:"revision"`
	Desired   string              `json:"desired"`
	Config    config052           `json:"config"`
	Owner     owner052            `json:"owner"`
	NFSPhase  string              `json:"nfs_phase"`
	NFSRecord *mountbroker.Record `json:"nfs_record,omitempty"`
}

type owner052 struct {
	Version        int    `json:"version"`
	Build          string `json:"build"`
	Root           string `json:"root"`
	Instance       string `json:"instance"`
	ConfigDigest   string `json:"config_digest"`
	ClaimID        string `json:"claim_id"`
	MountID        string `json:"mount_id"`
	StartupProbeID string `json:"startup_probe_id"`
}

type config052 struct {
	RedisURL            string `json:"redis_url"`
	FUSEPath            string `json:"fuse_path"`
	MountPoint          string `json:"mount_point"`
	VolumeName          string `json:"volume_name,omitempty"`
	ListenAddr          string `json:"listen_addr"`
	DBPath              string `json:"db_path"`
	CacheSize           string `json:"cache_size"`
	MetricsAddr         string `json:"metrics_addr"`
	LogFile             string `json:"log_file"`
	LogLevel            string `json:"log_level"`
	BucketOverride      string `json:"bucket_override"`
	JuiceFSBin          string `json:"juicefs_bin,omitempty"`
	SpoolDir            string `json:"spool_dir,omitempty"`
	FUSEMetricsAddr     string `json:"fuse_metrics_addr,omitempty"`
	NetControlURL       string `json:"net_control_url"`
	NetAuthKey          string `json:"net_authkey"`
	NetHostname         string `json:"net_hostname"`
	NetNASAddr          string `json:"net_nas_addr"`
	SpoolEnable         bool   `json:"spool_enable"`
	SpoolSizeGB         int    `json:"spool_size_gb"`
	ReplacementRecovery bool   `json:"replacement_recovery,omitempty"`
	NativePreviewWarm   bool   `json:"native_preview_warm"`
	OpenCacheTTL        string `json:"open_cache_ttl"`
	MemoryBufferMB      int    `json:"memory_buffer_mb"`
	MemBufFileLimitMB   int    `json:"membuf_file_limit_mb"`
	ReconcileSeconds    int    `json:"reconcile_seconds"`
	ObjectAccessKey     string `json:"object_access_key,omitempty"`
	ObjectSecretKey     string `json:"object_secret_key,omitempty"`
	EngineLevel         string `json:"engine_level,omitempty"`
}

// start052 is nil when 0.5.2 can start and mount with these records.
func start052(root, journalDirectory string, now mounttable.Snapshot) error {
	data, err := os.ReadFile(filepath.Join(root, servingDesiredLeaf))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var r desired052
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&r); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("desired record trailing data")
	}
	if canonical, err := json.Marshal(r); err != nil || !bytes.Equal(data, canonical) {
		return errors.New("desired record is not canonical")
	}
	if r.Version != 1 || r.Build == "" || r.Root != root || r.Revision == 0 {
		return errors.New("desired record identity or state unavailable")
	}
	if r.NFSPhase == "none" && r.NFSRecord != nil || r.NFSPhase == "bound" && (r.NFSRecord == nil || r.NFSRecord.OperationID == "") {
		return errors.New("contradictory NFS authority")
	}
	if r.Desired != "stopped" { // it is of another build
		return errors.New("legacy desired state is not stopped")
	}
	var journal *mountbroker.Record
	if r.Config.MountPoint != "" {
		journal, err = mountbroker.ReadRecordReadonly(journalDirectory, r.Config.MountPoint)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	_, ownerErr := os.Lstat(ownerIntentPath(root))
	if r.Owner != (owner052{}) || r.NFSPhase != "none" || r.NFSRecord != nil {
		if r.NFSPhase == "pending" {
			return errors.New("upgrade lacks exact stopped predecessor and lifetime fence")
		}
		if want := r.NFSRecord; r.NFSPhase == "bound" && (journal == nil || journal.OperationID != want.OperationID ||
			journal.BootID != want.BootID || journal.Spec != want.Spec || !reflect.DeepEqual(journal.Mount, want.Mount)) {
			return errors.New("legacy canonical NFS retirement or absence unconfirmed")
		}
		if journal != nil && (journal.State != mountbroker.Retired || journal.BootID != now.BootID) {
			return errors.New("NFS operation belongs to another boot, or is not retired")
		}
		if _, err := os.Lstat(filepath.Join(root, "volume-owner-retired-"+r.Owner.Instance+".json")); err != nil || ownerErr != nil {
			return errors.New("the owner is not known to be retired")
		}
	} else if ownerErr == nil {
		return errors.New("legacy succession lacks its stopped archive")
	}
	if journal != nil && journal.State != mountbroker.Retired {
		return errors.New("prior mount transaction requires broker reconciliation")
	}
	for _, e := range now.Entries {
		if strings.EqualFold(e.Path, r.Config.MountPoint) {
			return errors.New("still mounted")
		}
	}
	return nil
}

// olderVersionStarts: after "Stop everything" and Quit somebody installs 0.5.2
// again, as docs/mount-folder.md says. It refuses a mount folder with anything in
// it, so the line from the document opens that one. It refuses a service of
// another build too, so the Mac restarts in between.
func (m *simMac) olderVersionStarts() {
	m.t.Helper()
	if !m.marked {
		m.t.Fatal("something opened the folder before the line did")
	}
	closedMountFolder(m.t, m.cfg.MountPoint)
	if out, ok := openForOlderVersion(m.t, m.cfg.MountPoint, ""); !ok || folderState(m.t, m.cfg.MountPoint) != "-rwx------" {
		m.t.Fatalf("the line of the document: %s; the folder: %s", out, folderState(m.t, m.cfg.MountPoint))
	}
	m.marked = false
	if err := os.Remove(m.cfg.MountPoint); err != nil {
		m.t.Fatal(err)
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		m.t.Fatal(err)
	}
	journal, err := mountbroker.LocalJournalDirectory()
	if err != nil {
		m.t.Fatal(err)
	}
	now, _ := observeOwnedNFS(context.Background())
	for _, boot := range []string{now.BootID, "after a restart"} {
		now.BootID = boot
		if err := start052(scope.Root, journal, now); err != nil {
			m.t.Fatalf("JuiceMount 0.5.2 (%s) refuses the records of a complete Stop: %v", boot, err)
		}
	}
}

// The copy still refuses what 0.5.2 refuses.
func TestOlderVersionRefusesTheRecordsOfAVolumeInUse(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	journal, _ := mountbroker.LocalJournalDirectory()
	now, _ := observeOwnedNFS(context.Background())
	if err := start052(scope.Root, journal, now); err == nil {
		t.Fatal("a volume that is on")
	}
	m.quit() // its records name the owner and the mount
	now, _ = observeOwnedNFS(context.Background())
	if err := start052(scope.Root, journal, now); err != nil {
		t.Fatalf("Quit, in the same boot: %v", err)
	}
	now.BootID = "after a restart"
	if err := start052(scope.Root, journal, now); err == nil {
		t.Fatal("Quit, then a restart: 0.5.2 refuses that; is the copy still right?")
	}
}
