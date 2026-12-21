package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestLoadVolumeUnsupportedSuperBlockVersionReturnsError(t *testing.T) {
	dir := t.TempDir()

	// Create a valid sibling volume (volume 1).
	v1, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	v1.Close()

	// Create a corrupt volume 2 whose .dat has an all-zero superblock (version 0).
	corruptDat := filepath.Join(dir, "2.dat")
	corruptIdx := filepath.Join(dir, "2.idx")
	require.NoError(t, os.WriteFile(corruptDat, make([]byte, super_block.SuperBlockSize), 0644))
	require.NoError(t, os.WriteFile(corruptIdx, nil, 0644))

	// Loading volume 2 directly must return an error rather than terminating the process.
	_, err = NewVolume(dir, dir, "", 2, NeedleMapInMemory, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported volume 2 version 0")

	// DiskLocation startup must skip the corrupt volume and still load healthy volumes.
	loc := NewDiskLocation(dir, 8, util.MinFreeSpace{}, dir, types.HardDriveType, nil, stats.DiskIOProbeConfig{})
	defer loc.Close()
	loc.loadExistingVolumes(NeedleMapInMemory, 0)

	_, ok1 := loc.FindVolume(1)
	require.True(t, ok1, "healthy sibling volume 1 should load")
	_, ok2 := loc.FindVolume(2)
	require.False(t, ok2, "corrupt volume 2 should be skipped")
}

func TestCreateNewDataFileAtomicAndNoStrayFilesOnFailure(t *testing.T) {
	dir := t.TempDir()

	// Uninitialized superblock must fail before creating any .dat or .dat.tmp file.
	_, err := NewVolume(dir, dir, "", 9, NeedleMapInMemory, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
	require.Error(t, err)
	_, statDat := os.Stat(filepath.Join(dir, "9.dat"))
	require.True(t, os.IsNotExist(statDat), "9.dat must not be created on uninitialized superblock")
	_, statTmp := os.Stat(filepath.Join(dir, "9.dat.tmp"))
	require.True(t, os.IsNotExist(statTmp), "9.dat.tmp must not remain after failure")

	// Normal creation must leave a valid .dat and no leftover .dat.tmp.
	v, err := NewVolume(dir, dir, "", 10, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, needle.GetCurrentVersion(), v.Version())
	v.Close()

	_, statTmp = os.Stat(filepath.Join(dir, "10.dat.tmp"))
	require.True(t, os.IsNotExist(statTmp), "10.dat.tmp must be renamed into place")

	reloaded, err := NewVolume(dir, dir, "", 10, NeedleMapInMemory, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, needle.GetCurrentVersion(), reloaded.Version())
	reloaded.Close()
}
