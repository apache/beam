// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package local

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/io/filesystem"
	"github.com/google/go-cmp/cmp"
)

func TestLocal_FilesystemNew(t *testing.T) {
	ctx := context.Background()
	path := "/tmp/"
	c, err := filesystem.New(ctx, path)
	if err != nil {
		t.Fatalf("filesystem.New(ctx, %q) == %v, want nil", path, err)
	}

	if _, ok := c.(*fs); !ok {
		t.Errorf("filesystem.New(ctx, %q) type == %T, want *local.fs", path, c)
	}

	if err := c.Close(); err != nil {
		t.Errorf("c.Close() = %v, want nil", err)
	}
}

func TestLocal_direct(t *testing.T) {
	ctx := context.Background()
	dirPath := filepath.Join(os.TempDir(), "beamgolocalfilesystemtest")
	filePath := filepath.Join(dirPath, "file.txt")
	t.Cleanup(func() {
		os.RemoveAll(dirPath)
	})

	c, err := filesystem.New(ctx, filePath)
	if err != nil {
		t.Fatalf("filesystem.New(ctx, %q) == %v, want nil", filePath, err)
	}
	t.Cleanup(func() {
		c.Close()
	})

	wc, err := c.OpenWrite(ctx, filePath)
	if err != nil {
		t.Fatalf("OpenWrite(ctx, %q) == %v, want nil", filePath, err)
	}
	t.Cleanup(func() {
		wc.Close()
	})
	data := []byte("a meaningless sequence of test words")
	n, err := wc.Write(data)
	if got, want := n, len(data); err != nil || got != want {
		t.Fatalf("Write(data) = %v,%v, want %v, nil", got, err, want)
	}
	wc.Close()

	listGlob := filepath.Join(dirPath, "*.txt")
	files, err := c.List(ctx, listGlob)
	if err != nil {
		t.Fatalf("List(%q) = %v, want nil", listGlob, err)
	}

	if len(files) != 1 || (len(files) == 1 && files[0] != filePath) {
		t.Errorf("List(%v) = %v, want []string{%v}", listGlob, files, filePath)
	}

	size, err := c.Size(ctx, filePath)
	if got, want := size, int64(len(data)); err != nil || got != want {
		t.Errorf("Size(%q) = %v, %v, want %v, nil", filePath, got, err, want)
	}

	rc, err := c.OpenRead(ctx, filePath)
	if err != nil {
		t.Fatalf("OpenRead(ctx, %q) == %v, want nil", filePath, err)
	}
	t.Cleanup(func() {
		c.Close()
	})

	buf, err := io.ReadAll(rc)
	if got, want := n, len(buf); err != nil || got != want {
		t.Fatalf("ReadAll() = %v,%v, want %v, nil", got, err, want)
	}
	if got, want := string(data), string(buf); got != want {
		t.Errorf("ReadAll() = %v, want %v", got, want)
	}
}

func TestOpenSeekable(t *testing.T) {
	ctx := context.Background()
	const data = "header-payload-footer"
	fs := New(ctx)
	filename := filepath.Join(t.TempDir(), "data")
	defer fs.Close()
	if err := filesystem.Write(ctx, fs, filename, []byte(data)); err != nil {
		t.Fatal(err)
	}
	opener, ok := fs.(filesystem.SeekableOpener)
	if !ok {
		t.Fatalf("%T lacks SeekableOpener", fs)
	}
	reader, err := opener.OpenSeekable(ctx, filename)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, tc := range []struct {
		off    int64
		length int
		want   string
		eof    bool
	}{
		{15, 6, "footer", false}, {0, 6, "header", false}, {18, 8, "ter", true},
		{21, 1, "", true}, {30, 1, "", true}, {0, 0, "", false},
	} {
		p := make([]byte, tc.length)
		n, err := reader.ReadAt(p, tc.off)
		if n != len(tc.want) || string(p[:n]) != tc.want || (err == io.EOF) != tc.eof || (err != nil && err != io.EOF) {
			t.Errorf("ReadAt(%d,%d)=(%q,%v), want %q EOF=%v", tc.off, tc.length, p[:n], err, tc.want, tc.eof)
		}
	}
	if _, err := reader.ReadAt(make([]byte, 1), -1); err == nil {
		t.Error("negative offset accepted")
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Go(func() {
			for j := 0; j < 10; j++ {
				p := make([]byte, 6)
				off := (i + j) % (len(data) - len(p) + 1)
				want := data[off : off+len(p)]
				if n, err := reader.ReadAt(p, int64(off)); n != len(p) || err != nil || string(p) != want {
					t.Errorf("concurrent ReadAt(%d)=(%q,%d,%v), want %q", off, p, n, err, want)
				}
			}
		})
	}
	wg.Wait()
	checkOpenError := func(t *testing.T, path string, want error) {
		t.Helper()
		r, err := opener.OpenSeekable(ctx, path)
		if r != nil {
			r.Close()
			t.Errorf("OpenSeekable(%q) returned a non-nil reader of type %T", path, r)
		}
		if !errors.Is(err, want) {
			t.Errorf("OpenSeekable(%q) error=%v, want %v", path, err, want)
		}
	}
	checkOpenError(t, filename+"-missing", os.ErrNotExist)
	checkOpenError(t, filepath.Dir(filename), filesystem.ErrNotSeekable)
	t.Run("permission denied", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "write-only")
		if err := os.WriteFile(path, nil, 0200); err != nil {
			t.Fatal(err)
		}
		if f, err := os.Open(path); err == nil {
			f.Close()
			t.Skip("current user can read write-only files")
		} else if !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
		checkOpenError(t, path, os.ErrPermission)
	})
	if err := filesystem.Write(ctx, fs, filename+"-empty", nil); err != nil {
		t.Fatal(err)
	}
	empty, err := opener.OpenSeekable(ctx, filename+"-empty")
	if err != nil {
		t.Fatal(err)
	}
	defer empty.Close()
	if n, err := empty.ReadAt(make([]byte, 1), 0); n != 0 || err != io.EOF {
		t.Errorf("empty read=%d,%v", n, err)
	}
}

func TestLocal_util(t *testing.T) {
	ctx := context.Background()
	dirPath := filepath.Join(os.TempDir(), "beamgolocalfilesystemtest")
	filePath := filepath.Join(dirPath, "file.txt")
	t.Cleanup(func() {
		os.RemoveAll(dirPath)
	})

	c, err := filesystem.New(ctx, filePath)
	if err != nil {
		t.Fatalf("filesystem.New(ctx, %q) == %v, want nil", filePath, err)
	}
	t.Cleanup(func() {
		c.Close()
	})
	data := []byte("a meaningless sequence of test words")
	if err := filesystem.Write(ctx, c, filePath, data); err != nil {
		t.Fatalf("filesystem.Write(ctx, %q) == %v, want nil", filePath, err)
	}

	gotData, err := filesystem.Read(ctx, c, filePath)
	if err != nil {
		t.Fatalf("filesystem.Read(ctx, %q) == %v, want nil", filePath, err)
	}
	if got, want := string(data), string(gotData); got != want {
		t.Errorf("filesystem.Read() = %v, want %v", got, want)
	}
}

func TestLocal_listNoMatches(t *testing.T) {
	ctx := context.Background()
	fs := &fs{}

	dir := t.TempDir()
	glob := filepath.Join(dir, "foo*")

	got, err := fs.List(ctx, glob)
	if err != nil {
		t.Fatalf("List(%q) error = %v, want nil", glob, err)
	}

	want := []string(nil)
	if !cmp.Equal(got, want) {
		t.Errorf("List(%q) = %v, want %v", glob, got, want)
	}
}

func TestLocal_lastModified(t *testing.T) {
	ctx := context.Background()
	localFS := &fs{}

	dir := t.TempDir()
	filePath := filepath.Join(dir, "file.txt")

	// Account for time skew between system and go runtime.
	t1 := time.Now().Truncate(time.Second).Add(-time.Second)
	if err := filesystem.Write(ctx, localFS, filePath, []byte("")); err != nil {
		t.Fatalf("filesystem.Write(ctx, %q) error = %v, want nil", filePath, err)
	}
	t2 := time.Now().Truncate(time.Second).Add(2 * time.Second)

	got, err := localFS.LastModified(ctx, filePath)
	if err != nil {
		t.Fatalf("LastModified(%q) error = %v, want nil", filePath, err)
	}

	if got.Before(t1) || got.After(t2) {
		t.Errorf("LastModified(%q) = %v, want in range [%v, %v]", filePath, got, t1, t2)
	}
}

func TestLocal_rename(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	dirPath := filepath.Join(tempDir, "beamgolocalfilesystemtest")
	filePath1 := filepath.Join(dirPath, "file1.txt")
	filePath2 := filepath.Join(dirPath, "file2.txt")
	t.Cleanup(func() {
		os.RemoveAll(tempDir)
	})

	c, err := filesystem.New(ctx, dirPath)
	if err != nil {
		t.Fatalf("filesystem.New(ctx, %q) == %v, want nil", dirPath, err)
	}
	t.Cleanup(func() {
		c.Close()
	})
	data := []byte("a meaningless sequence of test words")
	if err := filesystem.Write(ctx, c, filePath1, data); err != nil {
		t.Fatalf("filesystem.Write(ctx, %q) == %v, want nil", filePath1, err)
	}

	if err := filesystem.Rename(ctx, c, filePath1, filePath2); err != nil {
		t.Fatalf("filesystem.Read(ctx, %q) == %v, want nil", filePath2, err)
	}

	gotData, err := filesystem.Read(ctx, c, filePath2)
	if err != nil {
		t.Fatalf("filesystem.Read(ctx, %q) == %v, want nil", filePath2, err)
	}
	if got, want := string(data), string(gotData); got != want {
		t.Errorf("filesystem.Read() = %v, want %v", got, want)
	}

	// Check that the old file doesn't exist.
	listGlob := filepath.Join(dirPath, "*.txt")
	files, err := c.List(ctx, listGlob)
	if err != nil {
		t.Fatalf("List(%q) = %v, want nil", listGlob, err)
	}

	if len(files) != 1 || (len(files) == 1 && files[0] != filePath2) {
		t.Errorf("List(%v) = %v, want []string{%v}", listGlob, files, filePath2)
	}
}

func TestLocal_copy(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	dirPath := filepath.Join(tempDir, "beamgolocalfilesystemtest")
	filePath1 := filepath.Join(dirPath, "file1.txt")
	filePath2 := filepath.Join(dirPath, "file2.txt")
	t.Cleanup(func() {
		os.RemoveAll(tempDir)
	})

	c, err := filesystem.New(ctx, dirPath)
	if err != nil {
		t.Fatalf("filesystem.New(ctx, %q) == %v, want nil", dirPath, err)
	}
	t.Cleanup(func() {
		c.Close()
	})
	data := []byte("a meaningless sequence of test words")
	if err := filesystem.Write(ctx, c, filePath1, data); err != nil {
		t.Fatalf("filesystem.Write(ctx, %q) == %v, want nil", filePath1, err)
	}

	if err := filesystem.Copy(ctx, c, filePath1, filePath2); err != nil {
		t.Fatalf("filesystem.Copy(ctx, %q) == %v, want nil", filePath2, err)
	}

	gotData, err := filesystem.Read(ctx, c, filePath2)
	if err != nil {
		t.Fatalf("filesystem.Read(ctx, %q) == %v, want nil", filePath2, err)
	}
	if got, want := string(data), string(gotData); got != want {
		t.Errorf("filesystem.Read() = %v, want %v", got, want)
	}

	// Reread old data to make sure that the file still exists.
	gotData, err = filesystem.Read(ctx, c, filePath1)
	if err != nil {
		t.Fatalf("filesystem.Read(ctx, %q) == %v, want nil", filePath1, err)
	}
	if got, want := string(data), string(gotData); got != want {
		t.Errorf("filesystem.Read() = %v, want %v", got, want)
	}

	listGlob := filepath.Join(dirPath, "*.txt")
	files, err := c.List(ctx, listGlob)
	if err != nil {
		t.Fatalf("List(%q) = %v, want nil", listGlob, err)
	}

	// Sort the strings to ensure stable output.
	sort.Strings(files)

	if files[0] != filePath1 {
		t.Errorf("List(%s) = %v, want []string{%s, %s}", listGlob, files, filePath1, filePath2)
	}
	if files[1] != filePath2 {
		t.Errorf("List(%s) = %v, want []string{%s, %s}", listGlob, files, filePath1, filePath2)
	}
}
