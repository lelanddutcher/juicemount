package nfs

import (
	"context"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/gather"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A question on the way serves a second caller only with the very rows that the
// caller would find now.
func TestPathQuestionIsReusedOnlyWithTheSameRows(t *testing.T) {
	x := newBoundCacheFixture(t)
	b := x.jfs.handler.cacheBinding.Load()
	observed, err := x.paths.CaptureCachePathContext(context.Background(), "media/clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	q := &pathQuestion{}
	if b.reusePathQuestion(q) != gather.AskAnew {
		t.Fatal("joined a question whose rows nobody has read yet")
	}
	q.State.observed.Store(&observed)
	if b.reusePathQuestion(q) != gather.Join {
		t.Fatal("the same rows did not join")
	}
	for i := range observed.Chain {
		other := observed
		other.Chain = append([]metadata.CachePathNode(nil), observed.Chain...)
		other.Chain[i].Token.Revision++
		q.State.observed.Store(&other)
		if b.reusePathQuestion(q) != gather.AskAnew {
			t.Fatalf("joined with another row of %s", other.Chain[i].Path)
		}
	}
}

// pathOnTheWay is the question for a file that the server has not answered yet.
func pathOnTheWay(b *cacheBinding, id metadata.CachedFileIdentity) *pathQuestion {
	return b.pathAsker.OnTheWay(func(k pathKey) bool { return k.current == id })
}
