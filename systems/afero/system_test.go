package afero_test

import (
	"context"
	"testing"

	"github.com/spf13/afero"
	wasi "github.com/stealthrocket/wasi-go"
	aferoSystem "github.com/stealthrocket/wasi-go/systems/afero"
)

func newTestSystem(t *testing.T) (*aferoSystem.System, wasi.FD) {
	t.Helper()
	fs := afero.NewMemMapFs()
	fs.MkdirAll("/testdir", 0755)

	sys := &aferoSystem.System{FS: fs}
	fd, err := sys.PreopenDir("/testdir", wasi.FDStat{
		FileType:         wasi.DirectoryType,
		RightsBase:       wasi.DirectoryRights | wasi.FileRights,
		RightsInheriting: wasi.DirectoryRights | wasi.FileRights,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sys.Close(context.Background()) })
	return sys, fd
}

func TestPathCreateDirectory(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	errno := sys.PathCreateDirectory(ctx, fd, "subdir")
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathCreateDirectory: %v", errno)
	}

	stat, errno := sys.PathFileStatGet(ctx, fd, 0, "subdir")
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathFileStatGet: %v", errno)
	}
	if stat.FileType != wasi.DirectoryType {
		t.Fatalf("expected DirectoryType, got %v", stat.FileType)
	}
}

func TestPathOpenReadWrite(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	// Create and write a file.
	fileFD, errno := sys.PathOpen(ctx, fd, 0, "hello.txt",
		wasi.OpenCreate, wasi.FDReadRight|wasi.FDWriteRight, 0, 0)
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathOpen (create): %v", errno)
	}

	data := []byte("hello, afero!")
	n, errno := sys.FDWrite(ctx, fileFD, []wasi.IOVec{data})
	if errno != wasi.ESUCCESS {
		t.Fatalf("FDWrite: %v", errno)
	}
	if int(n) != len(data) {
		t.Fatalf("wrote %d bytes, expected %d", n, len(data))
	}

	sys.FDClose(ctx, fileFD)

	// Re-open and read.
	fileFD, errno = sys.PathOpen(ctx, fd, 0, "hello.txt",
		0, wasi.FDReadRight, 0, 0)
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathOpen (read): %v", errno)
	}

	buf := make([]byte, 64)
	n, errno = sys.FDRead(ctx, fileFD, []wasi.IOVec{buf})
	if errno != wasi.ESUCCESS {
		t.Fatalf("FDRead: %v", errno)
	}
	if string(buf[:n]) != "hello, afero!" {
		t.Fatalf("read %q, expected %q", buf[:n], "hello, afero!")
	}

	sys.FDClose(ctx, fileFD)
}

func TestPathRemoveDirectory(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	sys.PathCreateDirectory(ctx, fd, "todelete")

	errno := sys.PathRemoveDirectory(ctx, fd, "todelete")
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathRemoveDirectory: %v", errno)
	}

	_, errno = sys.PathFileStatGet(ctx, fd, 0, "todelete")
	if errno == wasi.ESUCCESS {
		t.Fatal("expected error after removing directory")
	}
}

func TestPathUnlinkFile(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	fileFD, _ := sys.PathOpen(ctx, fd, 0, "removeme.txt",
		wasi.OpenCreate, wasi.FDWriteRight, 0, 0)
	sys.FDClose(ctx, fileFD)

	errno := sys.PathUnlinkFile(ctx, fd, "removeme.txt")
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathUnlinkFile: %v", errno)
	}

	_, errno = sys.PathFileStatGet(ctx, fd, 0, "removeme.txt")
	if errno == wasi.ESUCCESS {
		t.Fatal("expected error after unlinking file")
	}
}

func TestPathRename(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	fileFD, _ := sys.PathOpen(ctx, fd, 0, "old.txt",
		wasi.OpenCreate, wasi.FDWriteRight, 0, 0)
	sys.FDClose(ctx, fileFD)

	errno := sys.PathRename(ctx, fd, "old.txt", fd, "new.txt")
	if errno != wasi.ESUCCESS {
		t.Fatalf("PathRename: %v", errno)
	}

	_, errno = sys.PathFileStatGet(ctx, fd, 0, "old.txt")
	if errno == wasi.ESUCCESS {
		t.Fatal("old file should not exist after rename")
	}

	_, errno = sys.PathFileStatGet(ctx, fd, 0, "new.txt")
	if errno != wasi.ESUCCESS {
		t.Fatalf("new file should exist after rename: %v", errno)
	}
}

func TestFDReadDir(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	// Create some files.
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		fileFD, _ := sys.PathOpen(ctx, fd, 0, name,
			wasi.OpenCreate, wasi.FDWriteRight, 0, 0)
		sys.FDClose(ctx, fileFD)
	}

	entries := make([]wasi.DirEntry, 10)
	n, errno := sys.FDReadDir(ctx, fd, entries, 0, 4096)
	if errno != wasi.ESUCCESS {
		t.Fatalf("FDReadDir: %v", errno)
	}
	if n != 3 {
		t.Fatalf("expected 3 entries, got %d", n)
	}

	names := map[string]bool{}
	for _, e := range entries[:n] {
		names[string(e.Name)] = true
	}
	for _, expected := range []string{"a.txt", "b.txt", "c.txt"} {
		if !names[expected] {
			t.Fatalf("missing entry %q", expected)
		}
	}
}

func TestFDSeek(t *testing.T) {
	sys, fd := newTestSystem(t)
	ctx := context.Background()

	fileFD, _ := sys.PathOpen(ctx, fd, 0, "seek.txt",
		wasi.OpenCreate, wasi.FDReadRight|wasi.FDWriteRight|wasi.FDSeekRight, 0, 0)

	sys.FDWrite(ctx, fileFD, []wasi.IOVec{[]byte("0123456789")})

	off, errno := sys.FDSeek(ctx, fileFD, 5, wasi.SeekStart)
	if errno != wasi.ESUCCESS {
		t.Fatalf("FDSeek: %v", errno)
	}
	if off != 5 {
		t.Fatalf("expected offset 5, got %d", off)
	}

	buf := make([]byte, 5)
	n, errno := sys.FDRead(ctx, fileFD, []wasi.IOVec{buf})
	if errno != wasi.ESUCCESS {
		t.Fatalf("FDRead after seek: %v", errno)
	}
	if string(buf[:n]) != "56789" {
		t.Fatalf("read %q after seek, expected %q", buf[:n], "56789")
	}

	sys.FDClose(ctx, fileFD)
}
