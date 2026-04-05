package afero

import (
	"context"
	"io/fs"

	"github.com/spf13/afero"
	wasi "github.com/stealthrocket/wasi-go"
)

// dirReader implements wasi.Dir using afero.File.Readdir.
type dirReader struct {
	file    afero.File
	entries []fs.FileInfo
	index   int
}

func (d *dirReader) FDReadDir(ctx context.Context, entries []wasi.DirEntry, cookie wasi.DirCookie, bufferSizeBytes int) (int, wasi.Errno) {
	// Lazily read all directory entries on first call.
	if d.entries == nil {
		infos, err := d.file.Readdir(-1)
		if err != nil {
			return 0, makeErrno(err)
		}
		d.entries = infos
		d.index = 0
	}

	// Cookie is 1-based offset (0 means start).
	start := int(cookie)
	if start > len(d.entries) {
		return 0, wasi.ESUCCESS
	}

	n := 0
	remaining := bufferSizeBytes
	for i := start; i < len(d.entries) && n < len(entries); i++ {
		info := d.entries[i]
		name := info.Name()

		entrySize := wasi.SizeOfDirent + len(name)
		if remaining < entrySize {
			break
		}
		remaining -= entrySize

		var fileType wasi.FileType
		mode := info.Mode()
		switch {
		case mode.IsDir():
			fileType = wasi.DirectoryType
		case mode.IsRegular():
			fileType = wasi.RegularFileType
		case mode&fs.ModeSymlink != 0:
			fileType = wasi.SymbolicLinkType
		default:
			fileType = wasi.UnknownType
		}

		entries[n] = wasi.DirEntry{
			Next: wasi.DirCookie(i + 1),
			Type: fileType,
			Name: []byte(name),
		}
		n++
	}

	return n, wasi.ESUCCESS
}

func (d *dirReader) FDCloseDir(ctx context.Context) wasi.Errno {
	if err := d.file.Close(); err != nil {
		return makeErrno(err)
	}
	return wasi.ESUCCESS
}
