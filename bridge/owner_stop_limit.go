package main

import (
	"context"
	"time"
)

// One Stop or Quit can ask the volume's owner to stop more than once: again after
// the uploads had their time, for example. An owner that stands still answers none
// of them, and each question waited 90 s. They share one limit.
var (
	ownerStopLimit = 90 * time.Second // from the beginning of the Stop
	ownerStopLeast = 30 * time.Second // for the first question, when the Stop took long before it
)

// ownerStop is about the Stop under way. The caller holds globalLifecycleMu.
var ownerStop struct {
	until  time.Time
	silent error // the owner had its time and did not answer
}

func beginOwnerStop() {
	ownerStop.until, ownerStop.silent = time.Now().Add(ownerStopLimit), nil
}

func ownerStopContext() (context.Context, context.CancelFunc, error) {
	if ownerStop.silent != nil {
		return nil, nil, ownerStop.silent
	}
	until := ownerStop.until
	if least := time.Now().Add(ownerStopLeast); until.Before(least) {
		until = least
	}
	ctx, cancel := context.WithDeadline(context.Background(), until)
	return ctx, cancel, nil
}

func noteOwnerSilent(ctx context.Context, err error) {
	if err != nil && ctx.Err() != nil {
		ownerStop.silent = err
	}
}
