package metadata

import (
	"errors"
	"testing"
	"time"
)

// deepCachePathFixture is a/b/clip.mov, proven, with the folder a twice removed
// from the file.
func deepCachePathFixture(t *testing.T) (*Store, *CachePathEligibility, CachePathObservation, CachedFileIdentity) {
	t.Helper()
	s := newTestStore(t)
	for _, e := range []*Entry{
		cachePathTestEntry("a", true, 11, 1700000000),
		cachePathTestEntry("a/b", true, 12, 1700000000),
		cachePathTestEntry("a/b/clip.mov", false, 22, 1700000001),
	} {
		if err := s.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	gate, err := OpenCachePathEligibility(s)
	if err != nil {
		t.Fatal(err)
	}
	obs, err := gate.CaptureCachePath("a/b/clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	id, ok := s.LookupCachedFileIdentity("a/b/clip.mov")
	if !ok {
		t.Fatal("missing resident file identity")
	}
	return s, gate, obs, id
}

// The mirror learns a folder's new date only when its parent is read again, so
// for as long as a teammate works in the folder the server's date is newer. The
// file is the same, and its path is proven.
func TestCachePathProofAcceptsANewerFolderDate(t *testing.T) {
	_, gate, obs, id := deepCachePathFixture(t)
	proof := cachePathTestProof(obs, testCachePathBinding.FormatUUID)
	for i := range proof.Nodes[:2] {
		proof.Nodes[i].MtimeSec += 90
		proof.Nodes[i].MtimeNsec++
		proof.Nodes[i].Size += 4096
	}
	if err := gate.ConfirmCachePath(testCachePathBinding, obs, proof); err != nil {
		t.Fatalf("a folder's date refused an unchanged file: %v", err)
	}
	if !gate.CachePathEligible(testCachePathBinding, id) {
		t.Fatal("the proven path is not eligible")
	}
}

// What a folder's date could point to is found by what is still compared.
func TestCachePathProofCatchesEveryOtherPathOrVersion(t *testing.T) {
	for name, change := range map[string]func(*RedisPathProof){
		"the folder was replaced by one of the same name": func(p *RedisPathProof) {
			p.Nodes[1].Inode, p.Nodes[2].ParentInode = 99, 99
		},
		"the folder above it was replaced": func(p *RedisPathProof) {
			p.Nodes[0].Inode, p.Nodes[1].ParentInode = 98, 98
		},
		"the folder was moved below another folder":  func(p *RedisPathProof) { p.Nodes[1].ParentInode = 97 },
		"the folder is a file now":                   func(p *RedisPathProof) { p.Nodes[1].Type = jfsTypeFile },
		"the folder has another name":                func(p *RedisPathProof) { p.Nodes[1].Path = "a/c" },
		"another file was put in the file's place":   func(p *RedisPathProof) { p.Nodes[2].Inode = 23 },
		"the file was moved below another folder":    func(p *RedisPathProof) { p.Nodes[2].ParentInode = 96 },
		"the file has another size":                  func(p *RedisPathProof) { p.Nodes[2].Size++ },
		"the file has another date":                  func(p *RedisPathProof) { p.Nodes[2].MtimeSec-- },
		"the file's date differs by one nanosecond":  func(p *RedisPathProof) { p.Nodes[2].MtimeNsec++ },
		"the file's size does not fit":               func(p *RedisPathProof) { p.Nodes[2].Size = 1 << 63 },
		"the volume was restored to another one":     func(p *RedisPathProof) { p.FormatUUID = "format-two" },
		"the volume was restored to an older folder": func(p *RedisPathProof) { p.Nodes = p.Nodes[:2] },
	} {
		t.Run(name, func(t *testing.T) {
			_, gate, obs, id := deepCachePathFixture(t)
			proof := cachePathTestProof(obs, testCachePathBinding.FormatUUID)
			change(&proof)
			if err := gate.ConfirmCachePath(testCachePathBinding, obs, proof); !errors.Is(err, ErrCachePathIneligible) {
				t.Fatalf("accepted: %v", err)
			}
			if gate.CachePathEligible(testCachePathBinding, id) || gate.CachePathHolds(testCachePathBinding, id) {
				t.Fatal("a refused proof made the path usable")
			}
		})
	}
}

// A new date of a folder, once the mirror has it, does not end a promise. It
// does end CachePathEligible: a caller with a server proves the path again.
func TestCachePathHoldsThroughANewFolderDate(t *testing.T) {
	s, gate, obs, id := deepCachePathFixture(t)
	if err := gate.ConfirmCachePath(testCachePathBinding, obs, cachePathTestProof(obs, testCachePathBinding.FormatUUID)); err != nil {
		t.Fatal(err)
	}
	for _, folder := range []*Entry{cachePathTestEntry("a", true, 11, 1700000050), cachePathTestEntry("a/b", true, 12, 1700000060)} {
		if err := s.Insert(folder); err != nil {
			t.Fatal(err)
		}
	}
	if !gate.CachePathHolds(testCachePathBinding, id) {
		t.Fatal("a new date of a folder ended the promise for an unchanged file")
	}
	if !gate.CachePathObservationCurrent(obs) {
		t.Fatal("a new date of a folder ended a proof that was under way")
	}
	now, err := gate.CaptureCachePath("a/b/clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	if !SameCachePath(obs, now) {
		t.Fatal("the same file at the same place is taken for another one")
	}
	if gate.CachePathEligible(testCachePathBinding, id) {
		t.Fatal("the path is not proven again after a folder changed")
	}
	if _, ok := gate.SnapshotEligibleCachePath(testCachePathBinding, id); ok {
		t.Fatal("a save took over folder rows that are out of date")
	}
	if err := gate.ConfirmCachePath(testCachePathBinding, now, cachePathTestProof(now, testCachePathBinding.FormatUUID)); err != nil {
		t.Fatal(err)
	}
	if !gate.CachePathEligible(testCachePathBinding, id) {
		t.Fatal("the second proof did not count")
	}
}

// Each fact that places a folder counts by itself, also where the mirror
// changes two of them together (another inode gets another incarnation).
func TestSameCachePathComparesEveryFactOfAFolder(t *testing.T) {
	_, _, obs, _ := deepCachePathFixture(t)
	for name, tc := range map[string]struct {
		same   bool
		change func(*CachePathObservation, *CachePathNode)
	}{
		"nothing": {true, func(*CachePathObservation, *CachePathNode) {}},
		"date, size, version": {true, func(_ *CachePathObservation, n *CachePathNode) {
			n.MtimeSec++
			n.MtimeNsec++
			n.Size++
			n.Token.Revision++
		}},
		"inode":       {false, func(_ *CachePathObservation, n *CachePathNode) { n.Inode++ }},
		"incarnation": {false, func(_ *CachePathObservation, n *CachePathNode) { n.Token.Incarnation += "x" }},
		"name":        {false, func(_ *CachePathObservation, n *CachePathNode) { n.Path += "x" }},
		"row name":    {false, func(_ *CachePathObservation, n *CachePathNode) { n.Token.Path += "x" }},
		"parent":      {false, func(_ *CachePathObservation, n *CachePathNode) { n.ParentPath += "x" }},
		"type":        {false, func(_ *CachePathObservation, n *CachePathNode) { n.IsDir = false }},
		"path":        {false, func(o *CachePathObservation, _ *CachePathNode) { o.Path += "x" }},
		"store":       {false, func(o *CachePathObservation, _ *CachePathNode) { o.Epoch.StoreID += "x" }},
		"depth":       {false, func(o *CachePathObservation, _ *CachePathNode) { o.Chain = o.Chain[:2] }},
	} {
		other := obs
		other.Chain = append([]CachePathNode(nil), obs.Chain...)
		tc.change(&other, &other.Chain[1])
		if SameCachePath(obs, other) != tc.same || SameCachePath(other, obs) != tc.same {
			t.Errorf("another %s: same = %v", name, !tc.same)
		}
	}
}

// Everything else that happens to the file or to a folder above it ends both.
func TestCachePathHoldsEndsWithTheFileOrItsFolder(t *testing.T) {
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	again := func(t *testing.T, s *Store, name string, dir bool, inode uint64, sec int64) {
		t.Helper()
		must(t, s.Delete(name))
		must(t, s.Insert(cachePathTestEntry(name, dir, inode, sec)))
	}
	for name, change := range map[string]func(*testing.T, *Store){
		"the folder was replaced":               func(t *testing.T, s *Store) { must(t, s.Insert(cachePathTestEntry("a/b", true, 99, 1700000000))) },
		"the folder above it was replaced":      func(t *testing.T, s *Store) { must(t, s.Insert(cachePathTestEntry("a", true, 98, 1700000000))) },
		"the folder was removed":                func(t *testing.T, s *Store) { must(t, s.Delete("a/b")) },
		"the folder was removed and made again": func(t *testing.T, s *Store) { again(t, s, "a/b", true, 12, 1700000000) },
		"the folder is not on the server yet": func(t *testing.T, s *Store) {
			e := cachePathTestEntry("a/b", true, 12, 1700000000)
			e.LocalOnly = true
			must(t, s.Insert(e))
		},
		"another file was put in the file's place": func(t *testing.T, s *Store) {
			must(t, s.Insert(cachePathTestEntry("a/b/clip.mov", false, 23, 1700000001)))
		},
		"the file was removed and made again": func(t *testing.T, s *Store) { again(t, s, "a/b/clip.mov", false, 22, 1700000001) },
		"the file has another date": func(t *testing.T, s *Store) {
			must(t, s.Insert(cachePathTestEntry("a/b/clip.mov", false, 22, 1700000002)))
		},
		"the file has another size": func(t *testing.T, s *Store) { must(t, s.SetSizeExact("a/b/clip.mov", 13, time.Unix(1700000001, 123))) },
		"the file was written to, same size and date": func(t *testing.T, s *Store) {
			must(t, s.Insert(cachePathTestEntry("a/b/clip.mov", false, 22, 1700000001)))
		},
		"the folder was renamed": func(t *testing.T, s *Store) { _, err := s.RenameSubtreeSync("a/b", "a/c"); must(t, err) },
		"the folder was renamed, and back again": func(t *testing.T, s *Store) {
			_, err := s.RenameSubtreeSync("a/b", "a/c")
			must(t, err)
			_, err = s.RenameSubtreeSync("a/c", "a/b")
			must(t, err)
		},
		"the folder above was renamed, and back again": func(t *testing.T, s *Store) {
			_, err := s.RenameSubtreeSync("a", "z")
			must(t, err)
			_, err = s.RenameSubtreeSync("z", "a")
			must(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, gate, obs, id := deepCachePathFixture(t)
			must(t, gate.ConfirmCachePath(testCachePathBinding, obs, cachePathTestProof(obs, testCachePathBinding.FormatUUID)))
			if !gate.CachePathHolds(testCachePathBinding, id) {
				t.Fatal("the proven path does not hold")
			}
			change(t, s)
			if gate.CachePathHolds(testCachePathBinding, id) {
				t.Fatal("the promise for the old file holds")
			}
			if live, ok := s.LookupCachedFileIdentity("a/b/clip.mov"); ok && gate.CachePathHolds(testCachePathBinding, live) {
				t.Fatal("the new file took over the promise of the old one")
			}
			if gate.CachePathObservationCurrent(obs) {
				t.Fatal("a proof that was under way goes on")
			}
			if now, err := gate.CaptureCachePath("a/b/clip.mov"); err == nil && SameCachePath(obs, now) {
				t.Fatal("the changed path is taken for the same one")
			}
		})
	}
}

// BenchmarkCachePathProof is one proof without the network: capture, compare
// with the server's answer, record, and check in RAM.
func BenchmarkCachePathProof(b *testing.B) {
	s, err := Open(b.TempDir() + "/mirror.db")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	for _, e := range []*Entry{cachePathTestEntry("a", true, 11, 1700000000), cachePathTestEntry("a/b", true, 12, 1700000000),
		cachePathTestEntry("a/b/c", true, 13, 1700000000), cachePathTestEntry("a/b/c/clip.mov", false, 22, 1700000001)} {
		if err := s.Insert(e); err != nil {
			b.Fatal(err)
		}
	}
	gate, err := OpenCachePathEligibility(s)
	if err != nil {
		b.Fatal(err)
	}
	id, _ := s.LookupCachedFileIdentity("a/b/c/clip.mov")
	obs, err := gate.CaptureCachePath(id.Path)
	if err != nil {
		b.Fatal(err)
	}
	proof := cachePathTestProof(obs, testCachePathBinding.FormatUUID)
	b.Run("compare", func(b *testing.B) {
		for range b.N {
			if !proofMatchesCachePath(testCachePathBinding, obs, proof) {
				b.Fatal("refused")
			}
		}
	})
	if err := gate.ConfirmCachePath(testCachePathBinding, obs, proof); err != nil {
		b.Fatal(err)
	}
	b.Run("ram", func(b *testing.B) {
		for range b.N {
			if !gate.CachePathEligible(testCachePathBinding, id) {
				b.Fatal("refused")
			}
		}
	})
	b.Run("whole", func(b *testing.B) {
		for range b.N {
			obs, err := gate.CaptureCachePath(id.Path)
			if err != nil {
				b.Fatal(err)
			}
			if err := gate.ConfirmCachePath(testCachePathBinding, obs, proof); err != nil {
				b.Fatal(err)
			}
		}
	})
}
