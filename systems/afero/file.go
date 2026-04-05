package afero

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/afero"
	wasi "github.com/stealthrocket/wasi-go"
)

// File implements wasi.File backed by an afero.Fs.
type File struct {
	file afero.File
	fs   afero.Fs
	path string
}

// NewFile creates a File wrapping an afero.File.
func NewFile(f afero.File, afs afero.Fs, path string) *File {
	return &File{file: f, fs: afs, path: path}
}

func (f *File) FDAdvise(ctx context.Context, offset, length wasi.FileSize, advice wasi.Advice) wasi.Errno {
	return wasi.ENOSYS
}

func (f *File) FDAllocate(ctx context.Context, offset, length wasi.FileSize) wasi.Errno {
	return wasi.ENOSYS
}

func (f *File) FDClose(ctx context.Context) wasi.Errno {
	if err := f.file.Close(); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) FDDataSync(ctx context.Context) wasi.Errno {
	if err := f.file.Sync(); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) FDStatSetFlags(ctx context.Context, flags wasi.FDFlags) wasi.Errno {
	return wasi.ENOSYS
}

func (f *File) FDFileStatGet(ctx context.Context) (wasi.FileStat, wasi.Errno) {
	info, err := f.file.Stat()
	if err != nil {
		return wasi.FileStat{}, makeErrno(err)
	}
	return makeFileStat(info), wasi.ESUCCESS
}

func (f *File) FDFileStatSetSize(ctx context.Context, size wasi.FileSize) wasi.Errno {
	if err := f.file.Truncate(int64(size)); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) FDFileStatSetTimes(ctx context.Context, accessTime, modifyTime wasi.Timestamp, flags wasi.FSTFlags) wasi.Errno {
	atime := time.Time{}
	mtime := time.Time{}
	now := time.Now()

	if flags.Has(wasi.AccessTime) {
		if flags.Has(wasi.AccessTimeNow) {
			atime = now
		} else {
			atime = time.Unix(0, int64(accessTime))
		}
	}
	if flags.Has(wasi.ModifyTime) {
		if flags.Has(wasi.ModifyTimeNow) {
			mtime = now
		} else {
			mtime = time.Unix(0, int64(modifyTime))
		}
	}

	if err := f.fs.Chtimes(f.path, atime, mtime); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) FDPread(ctx context.Context, iovecs []wasi.IOVec, offset wasi.FileSize) (wasi.Size, wasi.Errno) {
	ra, ok := f.file.(io.ReaderAt)
	if !ok {
		return 0, wasi.ENOSYS
	}
	var total int
	for _, iov := range iovecs {
		n, err := ra.ReadAt(iov, int64(offset)+int64(total))
		total += n
		if err != nil {
			if err == io.EOF && total > 0 {
				break
			}
			return wasi.Size(total), makeErrno(err)
		}
	}
	return wasi.Size(total), wasi.ESUCCESS
}

func (f *File) FDPwrite(ctx context.Context, iovecs []wasi.IOVec, offset wasi.FileSize) (wasi.Size, wasi.Errno) {
	wa, ok := f.file.(io.WriterAt)
	if !ok {
		return 0, wasi.ENOSYS
	}
	var total int
	for _, iov := range iovecs {
		n, err := wa.WriteAt(iov, int64(offset)+int64(total))
		total += n
		if err != nil {
			return wasi.Size(total), makeErrno(err)
		}
	}
	return wasi.Size(total), wasi.ESUCCESS
}

func (f *File) FDRead(ctx context.Context, iovecs []wasi.IOVec) (wasi.Size, wasi.Errno) {
	var total int
	for _, iov := range iovecs {
		n, err := f.file.Read(iov)
		total += n
		if err != nil {
			if err == io.EOF && total > 0 {
				break
			}
			return wasi.Size(total), makeErrno(err)
		}
	}
	return wasi.Size(total), wasi.ESUCCESS
}

func (f *File) FDWrite(ctx context.Context, iovecs []wasi.IOVec) (wasi.Size, wasi.Errno) {
	var total int
	for _, iov := range iovecs {
		n, err := f.file.Write(iov)
		total += n
		if err != nil {
			return wasi.Size(total), makeErrno(err)
		}
	}
	return wasi.Size(total), wasi.ESUCCESS
}

func (f *File) FDSync(ctx context.Context) wasi.Errno {
	if err := f.file.Sync(); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) FDSeek(ctx context.Context, delta wasi.FileDelta, whence wasi.Whence) (wasi.FileSize, wasi.Errno) {
	var w int
	switch whence {
	case wasi.SeekStart:
		w = io.SeekStart
	case wasi.SeekCurrent:
		w = io.SeekCurrent
	case wasi.SeekEnd:
		w = io.SeekEnd
	default:
		return 0, wasi.EINVAL
	}
	off, err := f.file.Seek(int64(delta), w)
	if err != nil {
		return 0, makeErrno(err)
	}
	return wasi.FileSize(off), wasi.ESUCCESS
}

func (f *File) FDOpenDir(ctx context.Context) (wasi.Dir, wasi.Errno) {
	// Re-open the directory to get a fresh reader.
	dir, err := f.fs.Open(f.path)
	if err != nil {
		return nil, makeErrno(err)
	}
	return &dirReader{file: dir}, wasi.ESUCCESS
}

func (f *File) PathCreateDirectory(ctx context.Context, path string) wasi.Errno {
	fullPath := f.resolve(path)
	if err := f.fs.Mkdir(fullPath, 0755); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) PathFileStatGet(ctx context.Context, flags wasi.LookupFlags, path string) (wasi.FileStat, wasi.Errno) {
	fullPath := f.resolve(path)
	var info fs.FileInfo
	var err error
	if !flags.Has(wasi.SymlinkFollow) {
		if lstater, ok := f.fs.(afero.Lstater); ok {
			info, _, err = lstater.LstatIfPossible(fullPath)
		} else {
			info, err = f.fs.Stat(fullPath)
		}
	} else {
		info, err = f.fs.Stat(fullPath)
	}
	if err != nil {
		return wasi.FileStat{}, makeErrno(err)
	}
	return makeFileStat(info), wasi.ESUCCESS
}

func (f *File) PathFileStatSetTimes(ctx context.Context, lookupFlags wasi.LookupFlags, path string, accessTime, modifyTime wasi.Timestamp, fstFlags wasi.FSTFlags) wasi.Errno {
	fullPath := f.resolve(path)
	atime := time.Time{}
	mtime := time.Time{}
	now := time.Now()

	if fstFlags.Has(wasi.AccessTime) {
		if fstFlags.Has(wasi.AccessTimeNow) {
			atime = now
		} else {
			atime = time.Unix(0, int64(accessTime))
		}
	}
	if fstFlags.Has(wasi.ModifyTime) {
		if fstFlags.Has(wasi.ModifyTimeNow) {
			mtime = now
		} else {
			mtime = time.Unix(0, int64(modifyTime))
		}
	}

	if err := f.fs.Chtimes(fullPath, atime, mtime); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) PathLink(ctx context.Context, flags wasi.LookupFlags, oldPath string, newFile *File, newPath string) wasi.Errno {
	return wasi.ENOSYS
}

func (f *File) PathOpen(ctx context.Context, lookupFlags wasi.LookupFlags, path string, openFlags wasi.OpenFlags, rightsBase, rightsInheriting wasi.Rights, fdFlags wasi.FDFlags) (*File, wasi.Errno) {
	fullPath := f.resolve(path)

	oflags := 0
	if openFlags.Has(wasi.OpenDirectory) {
		rightsBase &= wasi.DirectoryRights
	}
	if openFlags.Has(wasi.OpenCreate) {
		oflags |= os.O_CREATE
	}
	if openFlags.Has(wasi.OpenExclusive) {
		oflags |= os.O_EXCL
	}
	if openFlags.Has(wasi.OpenTruncate) {
		oflags |= os.O_TRUNC
	}
	if fdFlags.Has(wasi.Append) {
		oflags |= os.O_APPEND
	}
	if fdFlags.Has(wasi.Sync) {
		oflags |= os.O_SYNC
	}

	switch {
	case openFlags.Has(wasi.OpenDirectory):
		oflags |= os.O_RDONLY
	case rightsBase.Has(wasi.FDReadRight) && rightsBase.Has(wasi.FDWriteRight):
		oflags |= os.O_RDWR
	case rightsBase.Has(wasi.FDReadRight):
		oflags |= os.O_RDONLY
	case rightsBase.Has(wasi.FDWriteRight):
		oflags |= os.O_WRONLY
	default:
		oflags |= os.O_RDONLY
	}

	mode := os.FileMode(0644)
	if openFlags.Has(wasi.OpenDirectory) {
		mode = 0
	}

	opened, err := f.fs.OpenFile(fullPath, oflags, mode)
	if err != nil {
		return nil, makeErrno(err)
	}

	// Verify it's a directory if OpenDirectory was requested.
	if openFlags.Has(wasi.OpenDirectory) {
		info, err := opened.Stat()
		if err != nil {
			opened.Close()
			return nil, makeErrno(err)
		}
		if !info.IsDir() {
			opened.Close()
			return nil, wasi.ENOTDIR
		}
	}

	return &File{file: opened, fs: f.fs, path: fullPath}, wasi.ESUCCESS
}

func (f *File) PathReadLink(ctx context.Context, path string, buffer []byte) (int, wasi.Errno) {
	if linker, ok := f.fs.(afero.LinkReader); ok {
		fullPath := f.resolve(path)
		target, err := linker.ReadlinkIfPossible(fullPath)
		if err != nil {
			return 0, makeErrno(err)
		}
		n := copy(buffer, target)
		if n == len(buffer) && n < len(target) {
			return n, wasi.ERANGE
		}
		return n, wasi.ESUCCESS
	}
	return 0, wasi.ENOSYS
}

func (f *File) PathRemoveDirectory(ctx context.Context, path string) wasi.Errno {
	fullPath := f.resolve(path)
	info, err := f.fs.Stat(fullPath)
	if err != nil {
		return makeErrno(err)
	}
	if !info.IsDir() {
		return wasi.ENOTDIR
	}
	if err := f.fs.Remove(fullPath); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) PathRename(ctx context.Context, oldPath string, newDir *File, newPath string) wasi.Errno {
	oldFull := f.resolve(oldPath)
	newFull := newDir.resolve(newPath)
	if err := f.fs.Rename(oldFull, newFull); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) PathSymlink(ctx context.Context, oldPath string, newPath string) wasi.Errno {
	if linker, ok := f.fs.(afero.Linker); ok {
		fullNew := f.resolve(newPath)
		if err := linker.SymlinkIfPossible(oldPath, fullNew); err != nil {
			return makeErrno(err)
		}
		return wasi.ESUCCESS
	}
	return wasi.ENOSYS
}

func (f *File) PathUnlinkFile(ctx context.Context, path string) wasi.Errno {
	fullPath := f.resolve(path)
	info, err := f.fs.Stat(fullPath)
	if err != nil {
		return makeErrno(err)
	}
	if info.IsDir() {
		return wasi.EISDIR
	}
	if err := f.fs.Remove(fullPath); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}

func (f *File) resolve(path string) string {
	return filepath.Join(f.path, path)
}

func makeFileStat(info fs.FileInfo) wasi.FileStat {
	var fileType wasi.FileType
	mode := info.Mode()
	switch {
	case mode.IsDir():
		fileType = wasi.DirectoryType
	case mode.IsRegular():
		fileType = wasi.RegularFileType
	case mode&fs.ModeSymlink != 0:
		fileType = wasi.SymbolicLinkType
	case mode&fs.ModeCharDevice != 0:
		fileType = wasi.CharacterDeviceType
	case mode&fs.ModeDevice != 0:
		fileType = wasi.BlockDeviceType
	case mode&fs.ModeSocket != 0:
		fileType = wasi.SocketStreamType
	default:
		fileType = wasi.UnknownType
	}

	mtime := wasi.Timestamp(info.ModTime().UnixNano())
	return wasi.FileStat{
		FileType:   fileType,
		Size:       wasi.FileSize(info.Size()),
		ModifyTime: mtime,
		AccessTime: mtime,
		ChangeTime: mtime,
	}
}

func makeErrno(err error) wasi.Errno {
	if err == nil {
		return wasi.ESUCCESS
	}
	if err == io.EOF {
		return wasi.ESUCCESS
	}
	// Handle standard fs errors that afero's in-memory implementations
	// return (these don't wrap syscall.Errno like real OS errors do).
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return wasi.ENOENT
	case errors.Is(err, fs.ErrExist):
		return wasi.EEXIST
	case errors.Is(err, fs.ErrPermission):
		return wasi.EACCES
	case errors.Is(err, fs.ErrInvalid):
		return wasi.EINVAL
	case errors.Is(err, fs.ErrClosed):
		return wasi.EIO
	}
	return wasi.MakeErrno(err)
}
