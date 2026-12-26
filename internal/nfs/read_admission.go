package nfs

import (
	"context"
	"syscall"
	"time"
)

// readPlaceWait is how long a READ waits for a place. When none gets free in
// this time, the places are held by READs of a slow server.
const readPlaceWait = 2 * time.Second

// waitForReadPlace waits in the goroutine of the READ. false: the READ has its
// answer, or its client has gone.
func (c *conn) waitForReadPlace(ctx context.Context, w *response) bool {
	defer c.Server.readsWaiting.Add(-1)
	wait, cancel := context.WithTimeout(ctx, readPlaceWait)
	defer cancel()
	w.slot.op = inflightOpName(w.req) // comeBack notes it for the watch over calls that hang
	if w.slot.comeBack(wait) == nil {
		return true
	}
	if ctx.Err() == nil {
		if err := c.rejectSaturatedRead(ctx, w); err != nil {
			c.Close()
		}
	}
	return false
}

// comeBackToRead gives a READ that has asked the server its place again. It
// waits as long as a READ that is new (readPlaceWait), and is then told to try
// later: the places are held by READs of a slow server.
func comeBackToRead(ctx context.Context, w *response) error {
	wait, cancel := context.WithTimeout(ctx, readPlaceWait)
	defer cancel()
	if w.slot.comeBack(wait) == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err // the client has gone
	}
	return readTransientStatusError(w, syscall.EAGAIN)
}

// rejectSaturatedRead answers "try later" without the handler: on the connection
// reader when too many READs wait, or for one that has waited too long.
// The existing finite response queue supplies egress backpressure if the client
// stops reading. It never waits for backend work or a data-read admission slot.
func (c *conn) rejectSaturatedRead(ctx context.Context, w *response) error {
	c.Server.rpcStarted()
	defer c.Server.rpcDone()
	start := time.Now()
	w.errorFmt = opAttrErrorFormatter // READ3resfail includes post_op_attr.
	if err := w.drain(ctx); err != nil {
		putResponseBuffer(w.writer)
		return err
	}
	if err := c.err(ctx, w, &NFSStatusError{NFSStatusJukebox, nil}); err != nil {
		putResponseBuffer(w.writer)
		return err
	}
	recordJukebox(inflightOpName(w.req))
	err := w.finish(ctx)
	rpcCount.Add(1)
	if obs := currentObserver(); obs != nil {
		obs(w.req.Header.Prog, w.req.Header.Proc, time.Since(start), err)
	}
	return err
}
