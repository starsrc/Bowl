package guestagent

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type mountCall struct {
	source string
	target string
	fstype string
	flags  uintptr
	data   string
}

type unmountCall struct {
	target string
	flags  int
}

type fakeSysOps struct {
	mu            sync.Mutex
	mounts        []mountCall
	unmounts      []unmountCall
	mkdirs        []string
	openedDirs    map[int]string
	closedFDs     []int
	pivots        [][2]string
	chdirs        []string
	nextFD        int
	activePaths   map[string]bool
	cgroupFD      int
	openCgroupErr error
	closedCgroup  []int
	events        []string
	freezeCgErr   error
	thawCgErr     error
	fiFreezeErr   error
	fiThawErr     error
	fiThawErrs    []error
	entropyErr    error
	vmGenIDErr    error
	clockErr      error
	dropCachesErr error
	entropySeeds  [][]byte
	vmGenIDs      []string
	wallClocks    []time.Time
	onFIFreeze    func(fd int) error
	onFIThaw      func(fd int) error
	onFreezeCg    func(dir string) error
	onThawCg      func(dir string) error
}

func newFakeSysOps() *fakeSysOps {
	return &fakeSysOps{
		openedDirs:    make(map[int]string),
		nextFD:        40,
		activePaths:   make(map[string]bool),
		cgroupFD:      -1,
		openCgroupErr: ErrUnsupportedOS,
	}
}

func (f *fakeSysOps) Mount(source, target, fstype string, flags uintptr, data string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mounts = append(f.mounts, mountCall{
		source: source,
		target: target,
		fstype: fstype,
		flags:  flags,
		data:   data,
	})
	f.activePaths[target] = true
	return nil
}

func (f *fakeSysOps) Unmount(target string, flags int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unmounts = append(f.unmounts, unmountCall{target: target, flags: flags})
	delete(f.activePaths, target)
	return nil
}

func (f *fakeSysOps) MkdirAll(path string, _ os.FileMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mkdirs = append(f.mkdirs, path)
	return nil
}

func (f *fakeSysOps) OpenDirFD(path string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fd := f.nextFD
	f.nextFD++
	f.openedDirs[fd] = path
	return fd, nil
}

func (f *fakeSysOps) CloseFD(fd int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closedFDs = append(f.closedFDs, fd)
	delete(f.openedDirs, fd)
	return nil
}

func (f *fakeSysOps) PivotRoot(newRoot, putOld string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pivots = append(f.pivots, [2]string{newRoot, putOld})
	return nil
}

func (f *fakeSysOps) Chdir(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chdirs = append(f.chdirs, path)
	return nil
}

func (f *fakeSysOps) OpenCgroupFD(path string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openCgroupErr != nil {
		return -1, f.openCgroupErr
	}
	f.events = append(f.events, "open_cgroup:"+path)
	return f.cgroupFD, nil
}

func (f *fakeSysOps) CloseCgroupFD(fd int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closedCgroup = append(f.closedCgroup, fd)
	f.events = append(f.events, "close_cgroup:"+strconv.Itoa(fd))
	return nil
}

func (f *fakeSysOps) FreezeCgroup(_ context.Context, cgroupDir string) error {
	f.mu.Lock()
	f.events = append(f.events, "freeze_cgroup:"+cgroupDir)
	hook := f.onFreezeCg
	err := f.freezeCgErr
	f.mu.Unlock()
	if hook != nil {
		return hook(cgroupDir)
	}
	return err
}

func (f *fakeSysOps) ThawCgroup(_ context.Context, cgroupDir string) error {
	f.mu.Lock()
	f.events = append(f.events, "thaw_cgroup:"+cgroupDir)
	hook := f.onThawCg
	err := f.thawCgErr
	f.mu.Unlock()
	if hook != nil {
		return hook(cgroupDir)
	}
	return err
}

func (f *fakeSysOps) FIFreeze(fd int) error {
	f.mu.Lock()
	f.events = append(f.events, "fifreeze:"+strconv.Itoa(fd))
	hook := f.onFIFreeze
	err := f.fiFreezeErr
	f.mu.Unlock()
	if hook != nil {
		return hook(fd)
	}
	return err
}

func (f *fakeSysOps) FIThaw(fd int) error {
	f.mu.Lock()
	f.events = append(f.events, "fithaw:"+strconv.Itoa(fd))
	hook := f.onFIThaw
	var err error
	if len(f.fiThawErrs) > 0 {
		err = f.fiThawErrs[0]
		f.fiThawErrs = f.fiThawErrs[1:]
	} else {
		err = f.fiThawErr
	}
	f.mu.Unlock()
	if hook != nil {
		return hook(fd)
	}
	return err
}

func (f *fakeSysOps) AddEntropy(seed []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, "add_entropy")
	f.entropySeeds = append(f.entropySeeds, append([]byte(nil), seed...))
	return f.entropyErr
}

func (f *fakeSysOps) NotifyVMGenID(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, "notify_vmgenid:"+id)
	f.vmGenIDs = append(f.vmGenIDs, id)
	return f.vmGenIDErr
}

func (f *fakeSysOps) SetWallClock(t time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, "set_wall_clock")
	f.wallClocks = append(f.wallClocks, t)
	return f.clockErr
}

func (f *fakeSysOps) DropCaches() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, "drop_caches")
	return f.dropCachesErr
}

func (f *fakeSysOps) recordEvent(ev string) {
	f.mu.Lock()
	f.events = append(f.events, ev)
	f.mu.Unlock()
}

func (f *fakeSysOps) snapshotEvents() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func TestC4Step28_GuestAgent_Bootstrap_MountsPseudoFSAndOverlayAndRetainsDetachedLowerExt4FD(t *testing.T) {
	ops := newFakeSysOps()
	st, err := Bootstrap(BootstrapConfig{
		MountOverlay:    true,
		LowerSource:     "/dev/pmem0",
		UpperSource:     "/dev/vda",
		LowerMountDir:   "/mnt/lower",
		UpperMountDir:   "/mnt/upper",
		OverlayMountDir: "/mnt/root",
	}, ops)
	require.NoError(t, err)

	wantPseudo := map[string]string{
		"/proc":          "proc",
		"/sys":           "sysfs",
		"/dev":           "devtmpfs",
		"/dev/pts":       "devpts",
		"/dev/shm":       "tmpfs",
		"/run":           "tmpfs",
		"/sys/fs/cgroup": "cgroup2",
	}
	gotMounts := make(map[string]mountCall)
	for _, m := range ops.mounts {
		gotMounts[m.target] = m
	}
	for target, fstype := range wantPseudo {
		m, ok := gotMounts[target]
		require.True(t, ok, "missing pseudo-fs mount %s", target)
		require.Equal(t, fstype, m.fstype)
	}

	lowerMnt, ok := gotMounts["/mnt/lower"]
	require.True(t, ok)
	require.Equal(t, "erofs", lowerMnt.fstype)
	require.NotZero(t, lowerMnt.flags&MSReadOnly)

	upperMnt, ok := gotMounts["/mnt/upper"]
	require.True(t, ok)
	require.Equal(t, "ext4", upperMnt.fstype)

	ovMnt, ok := gotMounts["/mnt/root"]
	require.True(t, ok)
	require.Equal(t, "overlay", ovMnt.fstype)
	require.Contains(t, ovMnt.data, "lowerdir=/mnt/lower")
	require.Contains(t, ovMnt.data, "upperdir=/mnt/upper/upper")
	require.Contains(t, ovMnt.data, "workdir=/mnt/upper/work")

	fd, ok := st.LowerExt4FD()
	require.True(t, ok)
	require.Equal(t, 40, fd)
	require.True(t, st.LowerExt4Detached())
	require.Equal(t, "/mnt/upper", ops.openedDirs[fd])
	require.False(t, ops.activePaths["/mnt/upper"], "lower ext4 mount must be detached from guest mount table")
	require.Contains(t, ops.unmounts, unmountCall{target: "/mnt/upper", flags: MNTDetach})

	require.NoError(t, st.Close())
	require.NoError(t, st.Close())
	_, ok = st.LowerExt4FD()
	require.False(t, ok)
	require.Equal(t, []int{40}, ops.closedFDs)
}

func TestC4Step28_GuestAgent_Reaper_SingleWait4TableDeliversExactExitCodesAndReapsOrphansWithoutECHILD(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reaper := NewReaper(ReaperOptions{})
	reaper.Start(ctx)
	defer func() { _ = reaper.Close() }()

	const count = 12
	handles := make([]*WaitHandle, count)
	spawnErrs := make([]error, count)
	var wg sync.WaitGroup
	for i := range count {
		idx := i
		wg.Go(func() {
			wantCode := idx % 7
			h, err := reaper.Spawn(func() (int, error) {
				cmd := exec.Command("/bin/sh", "-c", "exit "+strconv.Itoa(wantCode))
				if err := cmd.Start(); err != nil {
					return 0, err
				}
				pid := cmd.Process.Pid
				_ = cmd.Process.Release()
				return pid, nil
			})
			spawnErrs[idx] = err
			handles[idx] = h
		})
	}
	wg.Wait()
	for i := range count {
		require.NoError(t, spawnErrs[i])
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	for i, h := range handles {
		st, err := h.Wait(waitCtx)
		require.NoError(t, err)
		require.True(t, st.Exited)
		require.Equal(t, i%7, st.ExitCode)
		require.Zero(t, st.Signal)
	}

	var (
		fakeMu   sync.Mutex
		queue    = []ExitStatus{{PID: 99901, ExitCode: 0, Exited: true}, {PID: 99902, ExitCode: 42, Exited: true}}
		orphanRe = NewReaper(ReaperOptions{
			Wait4: func() (int, ExitStatus, bool, error) {
				fakeMu.Lock()
				defer fakeMu.Unlock()
				if len(queue) == 0 {
					return 0, ExitStatus{}, false, nil
				}
				st := queue[0]
				queue = queue[1:]
				return st.PID, st, true, nil
			},
		})
	)
	reaped := orphanRe.ReapOnce()
	require.Equal(t, 2, reaped)
	require.Equal(t, uint64(2), orphanRe.OrphansReaped())
	require.NoError(t, orphanRe.Close())
}
