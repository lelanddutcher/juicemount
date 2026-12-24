package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// An update normally hands the volume over (Quit, then the new service). But the
// previous version's service can also end while its volume is on: it crashes, it
// is killed, or the new app has to end it because it cannot let go of the volume
// any more. This service then holds the control socket, so that one is dead. What
// it left must end in order: the mount, the owner of the cache, the record.

func settleServiceOfOtherBuild(ctx context.Context) error {
	settle := func() error {
		globalLifecycleMu.Lock()
		defer globalLifecycleMu.Unlock()
		_, err := settleUnreadableServing()
		return err
	}
	err := settle()
	if err == nil {
		return nil
	}
	scope, _, scopeErr := selectedOwnerControlScope()
	if scopeErr != nil {
		return err
	}
	r, readErr := readServingDesiredRecord(scope, servingDesiredLeaf)
	if readErr != nil {
		return err
	}
	settleEarlierNFS(ctx, r.Config.MountPoint)
	if ctx.Err() != nil || !earlierMountOver(ctx, r.Config.MountPoint) {
		return err
	}
	if ownerErr := endOwnerOfOtherBuild(ctx, scope, r.Owner); ownerErr != nil {
		return fmt.Errorf("the volume owner of the previous version: %w", ownerErr)
	}
	return settle()
}

func earlierMountOver(ctx context.Context, path string) bool {
	if path == "" {
		return true
	}
	directory, err := mountbroker.LocalJournalDirectory()
	if err != nil {
		return false
	}
	over, err := priorServingNFSRetiredAcrossBoots(ctx, servingDesiredRecord{NFSPhase: "none", Config: ServerConfig{MountPoint: path}}, directory, true)
	return err == nil && over
}

// endOwnerOfOtherBuild asks the owner to unmount the cache and to end, as the
// service that started it does at Quit. Nothing is forced: while the cache is in
// use the owner refuses, and the next try asks again.
func endOwnerOfOtherBuild(ctx context.Context, scope appisolation.Scope, i volumeOwnerIntent) error {
	if i == (volumeOwnerIntent{}) || i.Build == version.Commit {
		return nil
	}
	if err := validateOwnerIntentForBuild(i, scope.Root, i.Build); err != nil {
		return err
	}
	ended := func() bool {
		l, err := acquireOwnerLifetime(scope)
		if err != nil {
			return false
		}
		l.close()
		return true
	}
	if ended() {
		return nil
	}
	path, err := shutdownOwnerSocketPath()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	ask := func(method string, args ...string) (servicecontrol.Response, error) {
		return servicecontrol.Call(ctx, path, servicecontrol.Request{Version: servicecontrol.ProtocolVersion, Build: i.Build, Method: method, Strings: args})
	}
	resp, err := ask("inspect", i.Instance, i.ConfigDigest)
	if err != nil {
		return err
	}
	var r volumeOwnerReceipt
	if resp.Error != "" || json.Unmarshal([]byte(resp.Text), &r) != nil || r.Instance != i.Instance || r.Build != i.Build {
		return errors.New("it does not answer as itself: " + resp.Error)
	}
	id := ""
	for _, op := range r.Operations {
		if op.Method == "stop" && op.State != "error" {
			id = op.ID // the dead service had asked already
		}
	}
	if id == "" {
		if id, err = randomOwnerID(); err != nil {
			return err
		}
	}
	if _, err := ownerOperationOfBuild(ctx, i.Build, path, i, "stop", id, nil, nil); err != nil {
		return err
	}
	if resp, err := ask("shutdown", i.Instance, ownerShutdownID(i), i.ConfigDigest); err == nil && resp.Error != "" {
		return errors.New(resp.Error)
	}
	for !ended() {
		select {
		case <-ctx.Done():
			return errors.New("it has not ended yet")
		case <-time.After(25 * time.Millisecond):
		}
	}
	return nil
}
