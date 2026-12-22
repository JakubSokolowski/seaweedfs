package storage

import (
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// On a replicated volume, the vacuum compaction must not drop a live entry whose record
// lies inside the .dat but cannot be read back: the other copies still hold
// the needle, and dropping the entry would turn this copy's read error into a
// "not found" answer for data the cluster acknowledged.
func TestCompactKeepsUnreadableNeedleOfReplicatedVolume(t *testing.T) {
	cases := []struct {
		name    string
		damage  func(t *testing.T, v *Volume, nv types.Offset)
		compact func(v *Volume) error
	}{
		{
			// The header no longer matches the index, as in a .dat whose bytes
			// were lost after a failed write-back.
			name:    "by index, zeroed header",
			damage:  zeroNeedleHeader,
			compact: func(v *Volume) error { return v.CompactByIndex(nil) },
		},
		{
			name:    "by index, damaged body",
			damage:  flipNeedleBodyByte,
			compact: func(v *Volume) error { return v.CompactByIndex(nil) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rp, err := super_block.NewReplicaPlacementFromString("002")
			if err != nil {
				t.Fatalf("replica placement: %v", err)
			}
			v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, rp, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			defer v.Close()

			for i := uint64(1); i <= 3; i++ {
				if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
					t.Fatalf("write needle %d: %v", i, err)
				}
			}
			damagedKey := types.Uint64ToNeedleId(2)
			nv, ok := v.nm.Get(damagedKey)
			if !ok {
				t.Fatalf("needle %d not in index", damagedKey)
			}
			tc.damage(t, v, nv.Offset)

			if err := tc.compact(v); err == nil {
				t.Fatalf("compaction dropped an unreadable needle of a replicated volume")
			}

			n := new(needle.Needle)
			n.Id = damagedKey
			if _, err := v.readNeedle(n, &ReadOption{}, nil); err == nil || errors.Is(err, ErrorNotFound) {
				t.Fatalf("read of the damaged needle: want a read error, got %v", err)
			}
		})
	}
}

// An unreplicated volume has no other copy to serve the needle, so the vacuum
// compaction still drops the unreadable entry instead of stalling.
func TestCompactDropsUnreadableNeedleOfUnreplicatedVolume(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	nv, _ := v.nm.Get(types.Uint64ToNeedleId(2))
	zeroNeedleHeader(t, v, nv.Offset)
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("CompactByIndex: %v", err)
	}
}

func zeroNeedleHeader(t *testing.T, v *Volume, offset types.Offset) {
	t.Helper()
	overwriteDat(t, v, offset.ToActualOffset(), make([]byte, types.NeedleHeaderSize))
}

func flipNeedleBodyByte(t *testing.T, v *Volume, offset types.Offset) {
	t.Helper()
	// The first body byte follows the header and the 4-byte DataSize field.
	at := offset.ToActualOffset() + types.NeedleHeaderSize + 4
	b := make([]byte, 1)
	if _, err := v.DataBackend.ReadAt(b, at); err != nil {
		t.Fatalf("read body byte: %v", err)
	}
	b[0] ^= 0xff
	overwriteDat(t, v, at, b)
}

func overwriteDat(t *testing.T, v *Volume, at int64, b []byte) {
	t.Helper()
	if _, err := v.DataBackend.WriteAt(b, at); err != nil {
		t.Fatalf("damage .dat: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}
}
