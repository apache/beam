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

package tools

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fnpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/fnexecution_v1"
)

func warningsFromCatcher(c *logCatcher) []string {
	var warnings []string
	for _, list := range c.msgs {
		for _, entry := range list.GetLogEntries() {
			if entry.GetSeverity() == fnpb.LogEntry_Severity_WARN {
				warnings = append(warnings, entry.GetMessage())
			}
		}
	}
	return warnings
}

func makeFakeEnv(initial map[string]string) (map[string]string, func(string) string, func(string, string) error) {
	env := make(map[string]string, len(initial))
	for k, v := range initial {
		env[k] = v
	}
	return env,
		func(k string) string { return env[k] },
		func(k, v string) error {
			env[k] = v
			return nil
		}
}

func TestConfigureGPUEnvironment_NoGPUNoMountedLibs(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	emptyLibDir := filepath.Join(tmp, "nvidia", "lib64")
	if err := os.MkdirAll(emptyLibDir, 0755); err != nil {
		t.Fatal(err)
	}
	ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
	if err := os.MkdirAll(ldSoConfDir, 0755); err != nil {
		t.Fatal(err)
	}

	env, getenv, setenv := makeFakeEnv(map[string]string{
		ldLibraryPathEnv: "/usr/local/cuda/lib64",
		pathEnv:          "/usr/bin",
	})
	ldconfigCalled := false
	catcher := &logCatcher{}
	logger := &Logger{client: catcher}

	cfg := gpuEnvConfig{
		driverLibDirs:    []string{emptyLibDir, filepath.Join(tmp, "missing")},
		driverBinDirs:    []string{filepath.Join(tmp, "nvidia", "bin")},
		gpuDevicePaths:   []string{filepath.Join(tmp, "dev", "nvidia0")},
		systemLibDirs:    []string{filepath.Join(tmp, "syslib")},
		ldSoConfDir:      ldSoConfDir,
		ldSoConfFilename: "zz-beam-nvidia.conf",
		ldconfigLockPath: filepath.Join(tmp, "ldconfig.lock"),
		getenv:           getenv,
		setenv:           setenv,
		runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
			ldconfigCalled = true
			return nil, nil
		},
	}

	configureGPUEnvironment(ctx, logger, cfg)

	if got, want := env[ldLibraryPathEnv], "/usr/local/cuda/lib64"; got != want {
		t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, want)
	}
	if got, want := env[pathEnv], "/usr/bin"; got != want {
		t.Errorf("PATH = %q, want %q", got, want)
	}
	if ldconfigCalled {
		t.Errorf("expected ldconfig not to be called when driver dirs are empty")
	}
	if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
		t.Errorf("expected no warnings, got %v", warnings)
	}
}

func TestConfigureGPUEnvironment_AppendsPreservingExistingAndUpdatesLdconfig(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
	libDir := filepath.Join(tmp, "nvidia", "lib")
	binDir := filepath.Join(tmp, "nvidia", "bin")
	ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
	devFile := filepath.Join(tmp, "nvidia0")

	for _, d := range []string{lib64Dir, libDir, binDir, ldSoConfDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "libnvidia-ml.so.1"), []byte("stub"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "nvidia-smi"), []byte("stub"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(devFile, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	env, getenv, setenv := makeFakeEnv(map[string]string{
		ldLibraryPathEnv: "/usr/local/cuda/lib64",
		pathEnv:          "/usr/local/bin:/usr/bin",
	})
	var refreshCalls int
	catcher := &logCatcher{}
	logger := &Logger{client: catcher}
	cachedLibPath := filepath.Join(lib64Dir, cudaDriverLib)

	cfg := gpuEnvConfig{
		driverLibDirs:    []string{lib64Dir, libDir},
		driverBinDirs:    []string{binDir},
		gpuDevicePaths:   []string{devFile},
		systemLibDirs:    []string{filepath.Join(tmp, "syslib")},
		ldSoConfDir:      ldSoConfDir,
		ldSoConfFilename: "zz-beam-nvidia.conf",
		ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
		getenv:           getenv,
		setenv:           setenv,
		runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
			if len(args) == 1 && args[0] == "-p" {
				if refreshCalls > 0 {
					return []byte("\t" + cudaDriverLib + " (libc6,x86-64) => " + cachedLibPath + "\n"), nil
				}
				return nil, nil
			}
			refreshCalls++
			return nil, nil
		},
	}

	configureGPUEnvironment(ctx, logger, cfg)

	sep := string(os.PathListSeparator)
	// Because ldconfig succeeded, LD_LIBRARY_PATH must remain untouched so
	// zz-beam-nvidia.conf retains lowest-precedence fallback ordering.
	if got, want := env[ldLibraryPathEnv], "/usr/local/cuda/lib64"; got != want {
		t.Errorf("LD_LIBRARY_PATH = %q, want unchanged %q", got, want)
	}
	wantPath := "/usr/local/bin:/usr/bin" + sep + binDir
	if got := env[pathEnv]; got != wantPath {
		t.Errorf("PATH = %q, want %q", got, wantPath)
	}

	confBytes, err := os.ReadFile(filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf"))
	if err != nil {
		t.Fatalf("expected zz-beam-nvidia.conf to be written: %v", err)
	}
	if got, want := string(confBytes), lib64Dir+"\n"+libDir+"\n"; got != want {
		t.Errorf("zz-beam-nvidia.conf = %q, want %q", got, want)
	}
	if refreshCalls != 1 {
		t.Errorf("expected 1 ldconfig refresh call, got %d", refreshCalls)
	}
	if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
		t.Errorf("expected no warnings when libcuda.so.1 is present, got %v", warnings)
	}

	// Verify no temp files remain in ldSoConfDir (only conf + lock file).
	entries, err := os.ReadDir(ldSoConfDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".beam-nvidia.tmp.") {
			t.Errorf("unexpected leftover temp file in ldSoConfDir: %s", entry.Name())
		}
	}

	// Second invocation with identical conf and cached libcuda should skip refreshing ldconfig.
	configureGPUEnvironment(ctx, logger, cfg)
	if refreshCalls != 1 {
		t.Errorf("expected ldconfig refresh to be skipped on idempotent second call, got %d calls", refreshCalls)
	}

	// Updating driverLibDirs should rewrite zz-beam-nvidia.conf and re-run ldconfig.
	cfg.driverLibDirs = []string{lib64Dir}
	configureGPUEnvironment(ctx, logger, cfg)
	if refreshCalls != 2 {
		t.Errorf("expected ldconfig refresh when driverLibDirs changes, got %d calls", refreshCalls)
	}
	confBytes, err = os.ReadFile(filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(confBytes), lib64Dir+"\n"; got != want {
		t.Errorf("updated zz-beam-nvidia.conf = %q, want %q", got, want)
	}
}

func TestConfigureGPUEnvironment_CudaCompatPrecedenceAndLdLibraryPathFallback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
	libDir := filepath.Join(tmp, "nvidia", "lib")
	compatDir := filepath.Join(tmp, "cuda", "compat")
	devFile := filepath.Join(tmp, "nvidia0")
	for _, d := range []string{lib64Dir, libDir, compatDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("host-driver"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "libnvidia-ml.so.1"), []byte("host-nvml"), 0644); err != nil {
		t.Fatal(err)
	}
	compatLib := filepath.Join(compatDir, cudaDriverLib)
	if err := os.WriteFile(compatLib, []byte("compat-driver"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(devFile, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	t.Run("ldconfig succeeds with cuda-compat cached preserves LD_LIBRARY_PATH", func(t *testing.T) {
		ldSoConfDir := filepath.Join(t.TempDir(), "ld.so.conf.d")
		if err := os.MkdirAll(ldSoConfDir, 0755); err != nil {
			t.Fatal(err)
		}
		env, getenv, setenv := makeFakeEnv(map[string]string{
			ldLibraryPathEnv: "/usr/local/cuda/lib64",
		})
		refreshCalls := 0
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}

		hostLib := filepath.Join(lib64Dir, cudaDriverLib)
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir, libDir},
			gpuDevicePaths:   []string{devFile},
			systemLibDirs:    []string{filepath.Join(tmp, "empty-syslib")},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					out := "\t" + cudaDriverLib + " (libc6,x86-64) => " + compatLib + "\n"
					if refreshCalls > 0 {
						out += "\t" + cudaDriverLib + " (libc6,x86-64) => " + hostLib + "\n"
					}
					return []byte(out), nil
				}
				refreshCalls++
				return nil, nil
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)

		if refreshCalls != 1 {
			t.Errorf("expected 1 ldconfig refresh call, got %d", refreshCalls)
		}
		if got, want := env[ldLibraryPathEnv], "/usr/local/cuda/lib64"; got != want {
			t.Errorf("LD_LIBRARY_PATH = %q, want unchanged %q to avoid shadowing cuda-compat", got, want)
		}
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings, got %v", warnings)
		}
	})

	t.Run("ldconfig unavailable with cuda-compat cached skips LD_LIBRARY_PATH mutation", func(t *testing.T) {
		env, getenv, setenv := makeFakeEnv(map[string]string{
			ldLibraryPathEnv: "/usr/local/cuda/lib64",
		})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}

		cfg := gpuEnvConfig{
			driverLibDirs:  []string{lib64Dir, libDir},
			gpuDevicePaths: []string{devFile},
			systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
			ldSoConfDir:    filepath.Join(tmp, "missing-ld.so.conf.d"),
			getenv:         getenv,
			setenv:         setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					return []byte("\t" + cudaDriverLib + " (libc6,x86-64) => " + compatLib + "\n"), nil
				}
				return nil, errors.New("permission denied")
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)

		if got, want := env[ldLibraryPathEnv], "/usr/local/cuda/lib64"; got != want {
			t.Errorf("LD_LIBRARY_PATH = %q, want unchanged %q when cuda-compat is cached", got, want)
		}
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings, got %v", warnings)
		}
	})

	t.Run("ldconfig unavailable without cached libcuda falls back to appending LD_LIBRARY_PATH", func(t *testing.T) {
		env, getenv, setenv := makeFakeEnv(map[string]string{
			ldLibraryPathEnv: "/usr/local/cuda/lib64",
		})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}

		cfg := gpuEnvConfig{
			driverLibDirs:  []string{lib64Dir, libDir},
			gpuDevicePaths: []string{devFile},
			systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
			ldSoConfDir:    filepath.Join(tmp, "missing-ld.so.conf.d"),
			getenv:         getenv,
			setenv:         setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return nil, errors.New("ldconfig not found")
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)

		sep := string(os.PathListSeparator)
		wantLD := "/usr/local/cuda/lib64" + sep + lib64Dir + sep + libDir
		if got := env[ldLibraryPathEnv]; got != wantLD {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, wantLD)
		}
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings when libcuda.so.1 is found via LD_LIBRARY_PATH fallback, got %v", warnings)
		}
	})

	t.Run("ldconfig exits 0 without indexing libDirs rolls back and falls back to LD_LIBRARY_PATH", func(t *testing.T) {
		ldSoConfDir := filepath.Join(t.TempDir(), "ld.so.conf.d")
		if err := os.MkdirAll(ldSoConfDir, 0755); err != nil {
			t.Fatal(err)
		}
		env, getenv, setenv := makeFakeEnv(map[string]string{
			ldLibraryPathEnv: "/usr/local/cuda/lib64",
		})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}

		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir, libDir},
			gpuDevicePaths:   []string{devFile},
			systemLibDirs:    []string{filepath.Join(tmp, "empty-syslib")},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
				}
				// Exits 0 without actually indexing zz-beam-nvidia.conf.
				return nil, nil
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)

		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		if _, err := os.Stat(confPath); !os.IsNotExist(err) {
			t.Errorf("expected conf file to be rolled back when ldconfig -p omits libDirs, stat err = %v", err)
		}
		sep := string(os.PathListSeparator)
		wantLD := "/usr/local/cuda/lib64" + sep + lib64Dir + sep + libDir
		if got := env[ldLibraryPathEnv]; got != wantLD {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, wantLD)
		}
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings after LD_LIBRARY_PATH fallback, got %v", warnings)
		}
	})
}

func TestConfigureGPUEnvironment_EmptyInitialEnvAndDeduplication(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
	if err := os.MkdirAll(lib64Dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
		t.Fatal(err)
	}

	env, getenv, setenv := makeFakeEnv(map[string]string{
		ldLibraryPathEnv: "",
	})

	cfg := gpuEnvConfig{
		driverLibDirs:  []string{lib64Dir},
		gpuDevicePaths: []string{filepath.Join(tmp, "no-gpu")},
		getenv:         getenv,
		setenv:         setenv,
	}

	configureGPUEnvironment(ctx, nil, cfg)
	if got := env[ldLibraryPathEnv]; got != lib64Dir {
		t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
	}

	// Second call should not duplicate lib64Dir.
	configureGPUEnvironment(ctx, nil, cfg)
	if got := env[ldLibraryPathEnv]; got != lib64Dir {
		t.Errorf("after second call LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
	}
}

func TestAppendUniquePaths_TrailingSlashAndEmptySegments(t *testing.T) {
	sep := string(os.PathListSeparator)
	existing := sep + "/usr/local/cuda/lib64/" + sep + sep + "/usr/local/nvidia/lib64/" + sep
	got, added := appendUniquePaths(existing, []string{"/usr/local/nvidia/lib64", "/usr/local/nvidia/lib"})
	want := "/usr/local/cuda/lib64/" + sep + "/usr/local/nvidia/lib64/" + sep + "/usr/local/nvidia/lib"
	if got != want {
		t.Errorf("appendUniquePaths() = %q, want %q", got, want)
	}
	if len(added) != 1 || added[0] != "/usr/local/nvidia/lib" {
		t.Errorf("added = %v, want [/usr/local/nvidia/lib]", added)
	}
}

func TestConfigureGPUEnvironment_LdconfigEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("ldconfig command failure does not block env update", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		env, getenv, setenv := makeFakeEnv(map[string]string{})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}

		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			gpuDevicePaths:   []string{filepath.Join(tmp, "no-gpu")},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(tmp, "ldconfig.lock"),
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("permission denied"), errors.New("exit status 1")
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)

		if got := env[ldLibraryPathEnv]; got != lib64Dir {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
		}
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings on ldconfig failure alone, got %v", warnings)
		}
	})

	t.Run("missing ldSoConfDir skips ldconfig gracefully", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		if err := os.MkdirAll(lib64Dir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		env, getenv, setenv := makeFakeEnv(map[string]string{})
		ldconfigRefreshCalled := false
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			gpuDevicePaths:   []string{filepath.Join(tmp, "no-gpu")},
			ldSoConfDir:      filepath.Join(tmp, "nonexistent-ld.so.conf.d"),
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(tmp, "ldconfig.lock"),
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 0 {
					ldconfigRefreshCalled = true
				}
				return nil, nil
			},
		}

		configureGPUEnvironment(ctx, nil, cfg)
		if got := env[ldLibraryPathEnv]; got != lib64Dir {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
		}
		if ldconfigRefreshCalled {
			t.Errorf("expected ldconfig refresh not to be called when ldSoConfDir does not exist")
		}
	})

	t.Run("unwritable ldSoConfDir skips ldconfig gracefully", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("skipping directory permission test on Windows or when running as root")
		}
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "readonly-ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(ldSoConfDir, 0555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(ldSoConfDir, 0755) })

		env, getenv, setenv := makeFakeEnv(map[string]string{})
		ldconfigRefreshCalled := false
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			gpuDevicePaths:   []string{filepath.Join(tmp, "no-gpu")},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(tmp, "ldconfig.lock"),
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 0 {
					ldconfigRefreshCalled = true
				}
				return nil, nil
			},
		}

		configureGPUEnvironment(ctx, nil, cfg)
		if got := env[ldLibraryPathEnv]; got != lib64Dir {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
		}
		if ldconfigRefreshCalled {
			t.Errorf("expected ldconfig refresh not to be called when conf file cannot be written")
		}
	})

	t.Run("lock acquisition failure skips ldconfig gracefully", func(t *testing.T) {
		if !supportsFileLock {
			t.Skip("file locking is not supported on this platform")
		}
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		lockAsDir := filepath.Join(tmp, "lock-is-a-dir")
		for _, d := range []string{lib64Dir, ldSoConfDir, lockAsDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		env, getenv, setenv := makeFakeEnv(map[string]string{})
		ldconfigRefreshCalled := false
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			gpuDevicePaths:   []string{filepath.Join(tmp, "no-gpu")},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: lockAsDir,
			getenv:           getenv,
			setenv:           setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 0 {
					ldconfigRefreshCalled = true
				}
				return nil, nil
			},
		}

		configureGPUEnvironment(ctx, nil, cfg)
		if got := env[ldLibraryPathEnv]; got != lib64Dir {
			t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, lib64Dir)
		}
		if ldconfigRefreshCalled {
			t.Errorf("expected ldconfig refresh not to be called when lock acquisition fails")
		}
	})

	t.Run("failed ldconfig cleans up conf and allows retry", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		cachedLibPath := filepath.Join(lib64Dir, cudaDriverLib)
		if err := os.WriteFile(cachedLibPath, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		shouldFail := true
		refreshAttempts := 0
		refreshed := false
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					if refreshed {
						return []byte("\t" + cudaDriverLib + " (libc6,x86-64) => " + cachedLibPath + "\n"), nil
					}
					return nil, nil
				}
				refreshAttempts++
				if shouldFail {
					return []byte("transient error"), errors.New("exit status 1")
				}
				refreshed = true
				return nil, nil
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); ok {
			t.Errorf("expected updateLdconfigCache to return false on ldconfig failure")
		}
		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		if _, err := os.Stat(confPath); !os.IsNotExist(err) {
			t.Errorf("expected newly created conf file to be removed after ldconfig failure, stat err = %v", err)
		}

		shouldFail = false
		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); !ok {
			t.Errorf("expected updateLdconfigCache to return true on successful retry")
		}
		if refreshAttempts != 2 {
			t.Errorf("expected retry attempt after earlier ldconfig failure, got %d attempts", refreshAttempts)
		}
		if _, err := os.Stat(confPath); err != nil {
			t.Errorf("expected conf file to exist after successful retry: %v", err)
		}
	})

	t.Run("pre-baked conf with stale cache still refreshes ldconfig", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		cachedLibPath := filepath.Join(lib64Dir, cudaDriverLib)
		if err := os.WriteFile(cachedLibPath, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		// Pre-bake zz-beam-nvidia.conf with matching content, simulating image build time.
		if err := os.WriteFile(filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf"), []byte(lib64Dir+"\n"), 0644); err != nil {
			t.Fatal(err)
		}

		refreshCalls := 0
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					if refreshCalls > 0 {
						return []byte("\t" + cudaDriverLib + " (libc6,x86-64) => " + cachedLibPath + "\n"), nil
					}
					// Simulate stale cache that does not yet contain libcuda.so.1.
					return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
				}
				refreshCalls++
				return nil, nil
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); !ok {
			t.Errorf("expected updateLdconfigCache to return true after refreshing stale cache")
		}
		if refreshCalls != 1 {
			t.Errorf("expected ldconfig refresh for pre-baked conf with stale cache, got %d calls", refreshCalls)
		}
	})

	t.Run("failed ldconfig restores prior conf content", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		priorContent := "/previous/nvidia/lib64\n"
		if err := os.WriteFile(confPath, []byte(priorContent), 0644); err != nil {
			t.Fatal(err)
		}

		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("transient error"), errors.New("exit status 1")
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); ok {
			t.Errorf("expected updateLdconfigCache to return false on ldconfig failure")
		}
		got, err := os.ReadFile(confPath)
		if err != nil {
			t.Fatalf("expected prior conf file to be preserved: %v", err)
		}
		if string(got) != priorContent {
			t.Errorf("conf content after failed ldconfig = %q, want restored %q", string(got), priorContent)
		}
	})

	t.Run("zero-exit ldconfig not indexing libDirs restores prior conf and resyncs cache", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		priorContent := "/previous/nvidia/lib64\n"
		if err := os.WriteFile(confPath, []byte(priorContent), 0644); err != nil {
			t.Fatal(err)
		}

		var confAtEachRefresh []string
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
				}
				data, err := os.ReadFile(confPath)
				if err != nil {
					t.Errorf("failed to read confPath during ldconfig: %v", err)
				}
				confAtEachRefresh = append(confAtEachRefresh, string(data))
				return nil, nil
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); ok {
			t.Errorf("expected updateLdconfigCache to return false when ldconfig -p omits libDirs")
		}
		if len(confAtEachRefresh) != 2 {
			t.Fatalf("expected 2 ldconfig calls (initial refresh + rollback resync), got %d", len(confAtEachRefresh))
		}
		if confAtEachRefresh[0] != lib64Dir+"\n" {
			t.Errorf("first ldconfig saw conf %q, want %q", confAtEachRefresh[0], lib64Dir+"\n")
		}
		if confAtEachRefresh[1] != priorContent {
			t.Errorf("rollback resync ldconfig saw conf %q, want restored %q", confAtEachRefresh[1], priorContent)
		}
		got, err := os.ReadFile(confPath)
		if err != nil {
			t.Fatalf("expected prior conf file to be preserved: %v", err)
		}
		if string(got) != priorContent {
			t.Errorf("final conf content = %q, want %q", string(got), priorContent)
		}
	})

	t.Run("zero-exit ldconfig not indexing libDirs with matching conf skips rollback resync", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		content := lib64Dir + "\n"
		if err := os.WriteFile(confPath, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}

		refreshCalls := 0
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
				}
				refreshCalls++
				return nil, nil
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); ok {
			t.Errorf("expected updateLdconfigCache to return false when ldconfig -p omits libDirs")
		}
		if refreshCalls != 1 {
			t.Errorf("expected exactly 1 ldconfig call (no redundant rollback resync when conf already matched), got %d", refreshCalls)
		}
		got, err := os.ReadFile(confPath)
		if err != nil {
			t.Fatalf("expected pre-baked conf file to remain intact: %v", err)
		}
		if string(got) != content {
			t.Errorf("conf content = %q, want unchanged %q", string(got), content)
		}
	})

	t.Run("pre-baked conf still refreshes when ldconfig only has libcuda from another dir", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		compatDir := filepath.Join(tmp, "cuda", "compat")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, compatDir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		hostLib := filepath.Join(lib64Dir, cudaDriverLib)
		if err := os.WriteFile(hostLib, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		compatLib := filepath.Join(compatDir, cudaDriverLib)
		if err := os.WriteFile(compatLib, []byte("compat-stub"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf"), []byte(lib64Dir+"\n"), 0644); err != nil {
			t.Fatal(err)
		}

		refreshCalls := 0
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					out := "\t" + cudaDriverLib + " (libc6,x86-64) => " + compatLib + "\n"
					if refreshCalls > 0 {
						out += "\t" + cudaDriverLib + " (libc6,x86-64) => " + hostLib + "\n"
					}
					return []byte(out), nil
				}
				refreshCalls++
				return nil, nil
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); !ok {
			t.Errorf("expected updateLdconfigCache to return true after refreshing")
		}
		if refreshCalls != 1 {
			t.Errorf("expected ldconfig refresh when cached libcuda.so.1 is from an unrelated dir, got %d calls", refreshCalls)
		}
	})

	t.Run("non-libcuda dir with matching conf checks ldconfigOutputHasDirEntry", func(t *testing.T) {
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		otherDir := filepath.Join(tmp, "other")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, otherDir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		nvmlPath := filepath.Join(lib64Dir, "libnvidia-ml.so.1")
		if err := os.WriteFile(nvmlPath, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		otherLibPath := filepath.Join(otherDir, "libnvidia-ml.so.1")
		if err := os.WriteFile(otherLibPath, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf"), []byte(lib64Dir+"\n"), 0644); err != nil {
			t.Fatal(err)
		}

		// Cache hit: ldconfig -p lists an existing file inside lib64Dir -> skips refresh.
		refreshCalls := 0
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					return []byte("\tlibnvidia-ml.so.1 (libc6,x86-64) => " + nvmlPath + "\n"), nil
				}
				refreshCalls++
				return nil, nil
			},
		}
		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); !ok {
			t.Errorf("expected updateLdconfigCache to return true on dir-entry cache hit")
		}
		if refreshCalls != 0 {
			t.Errorf("expected ldconfig refresh to be skipped on dir-entry cache hit, got %d calls", refreshCalls)
		}

		// Cache miss: ldconfig -p only lists entries from another dir or stale path -> runs refresh.
		cfg.runLdconfig = func(ctx context.Context, args ...string) ([]byte, error) {
			if len(args) == 1 && args[0] == "-p" {
				if refreshCalls > 0 {
					return []byte("\tlibnvidia-ml.so.1 (libc6,x86-64) => " + nvmlPath + "\n"), nil
				}
				return []byte(
					"\tlibnvidia-ml.so.1 (libc6,x86-64) => " + otherLibPath + "\n" +
						"\tlibstale.so.1 (libc6,x86-64) => " + filepath.Join(lib64Dir, "missing.so.1") + "\n",
				), nil
			}
			refreshCalls++
			return nil, nil
		}
		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); !ok {
			t.Errorf("expected updateLdconfigCache to return true after dir-entry cache-miss refresh")
		}
		if refreshCalls != 1 {
			t.Errorf("expected ldconfig refresh on dir-entry cache miss, got %d calls", refreshCalls)
		}
	})

	t.Run("unreadable existing conf file skips ldconfig and preserves file", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("skipping file permission test on Windows or when running as root")
		}
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}
		confPath := filepath.Join(ldSoConfDir, "zz-beam-nvidia.conf")
		priorContent := "/existing/protected/lib64\n"
		if err := os.WriteFile(confPath, []byte(priorContent), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(confPath, 0000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(confPath, 0600) })

		ldconfigCalled := false
		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				ldconfigCalled = true
				return nil, errors.New("should not be called")
			},
		}

		if ok := updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}); ok {
			t.Errorf("expected updateLdconfigCache to return false when existing conf file is unreadable")
		}
		if ldconfigCalled {
			t.Errorf("expected ldconfig not to be called when existing conf file is unreadable")
		}
		info, err := os.Stat(confPath)
		if err != nil {
			t.Fatalf("expected existing conf file to remain intact: %v", err)
		}
		if got := info.Mode().Perm(); got != 0000 {
			t.Errorf("conf file permissions = %04o, want 0000", got)
		}
		if err := os.Chmod(confPath, 0600); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(confPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != priorContent {
			t.Errorf("conf content = %q, want %q", string(got), priorContent)
		}
	})

	t.Run("concurrent updates are serialized and refresh once", func(t *testing.T) {
		if !supportsFileLock {
			t.Skip("file locking is not supported on this platform")
		}
		tmp := t.TempDir()
		lib64Dir := filepath.Join(tmp, "nvidia", "lib64")
		ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
		for _, d := range []string{lib64Dir, ldSoConfDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		cachedLibPath := filepath.Join(lib64Dir, cudaDriverLib)
		if err := os.WriteFile(cachedLibPath, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		var inFlight atomic.Int32
		var maxConcurrent atomic.Int32
		var refreshCalls atomic.Int32

		cfg := gpuEnvConfig{
			driverLibDirs:    []string{lib64Dir},
			ldSoConfDir:      ldSoConfDir,
			ldSoConfFilename: "zz-beam-nvidia.conf",
			ldconfigLockPath: filepath.Join(ldSoConfDir, ".beam-nvidia.lock"),
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 1 && args[0] == "-p" {
					if refreshCalls.Load() > 0 {
						return []byte("\t" + cudaDriverLib + " (libc6,x86-64) => " + cachedLibPath + "\n"), nil
					}
					return nil, nil
				}
				cur := inFlight.Add(1)
				for {
					prev := maxConcurrent.Load()
					if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				refreshCalls.Add(1)
				inFlight.Add(-1)
				return nil, nil
			},
		}

		const workers = 4
		var succeeded atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				if updateLdconfigCache(ctx, nil, cfg, []string{lib64Dir}) {
					succeeded.Add(1)
				}
			}()
		}
		wg.Wait()

		if got := succeeded.Load(); got != workers {
			t.Errorf("expected all %d concurrent callers to return true, got %d", workers, got)
		}

		if got := maxConcurrent.Load(); got != 1 {
			t.Errorf("expected serialized ldconfig execution (max concurrency 1), got %d", got)
		}
		if got := refreshCalls.Load(); got != 1 {
			t.Errorf("expected exactly 1 ldconfig refresh across %d concurrent callers, got %d", workers, got)
		}
	})
}

func TestFindLdconfigPath(t *testing.T) {
	tmp := t.TempDir()
	fallbackBin := filepath.Join(tmp, "ldconfig")
	if err := os.WriteFile(fallbackBin, []byte("stub"), 0755); err != nil {
		t.Fatal(err)
	}
	dirEntry := filepath.Join(tmp, "ldconfig-dir")
	if err := os.MkdirAll(dirEntry, 0755); err != nil {
		t.Fatal(err)
	}

	t.Run("prefers LookPath", func(t *testing.T) {
		got, err := findLdconfigPath(func(string) (string, error) { return "/custom/ldconfig", nil }, []string{fallbackBin})
		if err != nil || got != "/custom/ldconfig" {
			t.Errorf("findLdconfigPath() = (%q, %v), want (/custom/ldconfig, nil)", got, err)
		}
	})

	t.Run("falls back when not in PATH and skips directories", func(t *testing.T) {
		got, err := findLdconfigPath(func(string) (string, error) { return "", errors.New("not in PATH") }, []string{dirEntry, fallbackBin})
		if err != nil || got != fallbackBin {
			t.Errorf("findLdconfigPath() = (%q, %v), want (%q, nil)", got, err, fallbackBin)
		}
	})

	t.Run("returns error when missing everywhere", func(t *testing.T) {
		if _, err := findLdconfigPath(func(string) (string, error) { return "", errors.New("not in PATH") }, []string{filepath.Join(tmp, "missing")}); err == nil {
			t.Errorf("expected error when ldconfig is missing everywhere")
		}
	})
}

func TestConfigureGPUEnvironment_WarnsWhenGPUAttachedButLibcudaMissing(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	devFile := filepath.Join(tmp, "nvidia0")
	if err := os.WriteFile(devFile, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	validOtherLib := filepath.Join(tmp, "libcuda.so.10")
	if err := os.WriteFile(validOtherLib, []byte("stub"), 0644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name        string
		ldPath      string
		setup       func(t *testing.T) string
		runLdconfig func(ctx context.Context, args ...string) ([]byte, error)
	}{
		{
			name:   "not in LD_LIBRARY_PATH or ldconfig",
			ldPath: "/usr/local/cuda/lib64",
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
			},
		},
		{
			name:   "ldconfig -p returns error",
			ldPath: "",
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return nil, errors.New("ldconfig not found")
			},
		},
		{
			name: "dangling symlink in LD_LIBRARY_PATH",
			setup: func(t *testing.T) string {
				danglingDir := filepath.Join(t.TempDir(), "dangling")
				if err := os.MkdirAll(danglingDir, 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(tmp, "does-not-exist"), filepath.Join(danglingDir, cudaDriverLib)); err != nil {
					if runtime.GOOS == "windows" {
						t.Skipf("symlinks not supported without elevated privileges on Windows: %v", err)
					}
					t.Fatal(err)
				}
				return danglingDir
			},
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return nil, errors.New("ldconfig not found")
			},
		},
		{
			name: "directory named libcuda.so.1 in LD_LIBRARY_PATH",
			setup: func(t *testing.T) string {
				dirWithSubdir := filepath.Join(t.TempDir(), "nvidia-lib64")
				if err := os.MkdirAll(filepath.Join(dirWithSubdir, cudaDriverLib), 0755); err != nil {
					t.Fatal(err)
				}
				return dirWithSubdir
			},
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return nil, errors.New("ldconfig not found")
			},
		},
		{
			name:   "substring SONAME collision in ldconfig -p",
			ldPath: "",
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("\tlibcuda.so.10 (libc6,x86-64) => " + validOtherLib + "\n"), nil
			},
		},
		{
			name:   "stale path in ldconfig -p",
			ldPath: "",
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("\tlibcuda.so.1 (libc6,x86-64) => " + filepath.Join(tmp, "missing-libcuda.so.1") + "\n"), nil
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ldPath := tc.ldPath
			if tc.setup != nil {
				ldPath = tc.setup(t)
			}
			_, getenv, setenv := makeFakeEnv(map[string]string{
				ldLibraryPathEnv: ldPath,
			})
			catcher := &logCatcher{}
			logger := &Logger{client: catcher}

			cfg := gpuEnvConfig{
				driverLibDirs:  []string{filepath.Join(tmp, "missing")},
				gpuDevicePaths: []string{devFile},
				systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
				getenv:         getenv,
				setenv:         setenv,
				runLdconfig:    tc.runLdconfig,
			}

			configureGPUEnvironment(ctx, logger, cfg)

			warnings := warningsFromCatcher(catcher)
			if len(warnings) != 1 {
				t.Fatalf("expected 1 warning, got %d: %v", len(warnings), warnings)
			}
			if !strings.Contains(warnings[0], cudaDriverLib) || !strings.Contains(warnings[0], ldLibraryPathEnv) {
				t.Errorf("unexpected warning message: %q", warnings[0])
			}
		})
	}
}

func TestConfigureGPUEnvironment_NoWarningWhenLibcudaInLdconfigOrSystemDir(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	devFile := filepath.Join(tmp, "nvidia0")
	if err := os.WriteFile(devFile, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	t.Run("via ldconfig cache", func(t *testing.T) {
		cachedLib := filepath.Join(tmp, "cached", cudaDriverLib)
		if err := os.MkdirAll(filepath.Dir(cachedLib), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cachedLib, []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		_, getenv, setenv := makeFakeEnv(map[string]string{})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}
		cfg := gpuEnvConfig{
			gpuDevicePaths: []string{devFile},
			systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
			getenv:         getenv,
			setenv:         setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("\tlibcuda.so.1 (libc6,x86-64) => " + cachedLib + "\n"), nil
			},
		}

		configureGPUEnvironment(ctx, logger, cfg)
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings when libcuda.so.1 is in ldconfig cache, got %v", warnings)
		}
	})

	t.Run("via system lib dir", func(t *testing.T) {
		sysLibDir := filepath.Join(tmp, "syslib")
		if err := os.MkdirAll(sysLibDir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sysLibDir, cudaDriverLib), []byte("stub"), 0644); err != nil {
			t.Fatal(err)
		}

		_, getenv, setenv := makeFakeEnv(map[string]string{})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}
		cfg := gpuEnvConfig{
			gpuDevicePaths: []string{devFile},
			systemLibDirs:  []string{sysLibDir},
			getenv:         getenv,
			setenv:         setenv,
		}

		configureGPUEnvironment(ctx, logger, cfg)
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings when libcuda.so.1 is in system lib dir, got %v", warnings)
		}
	})

	t.Run("directory at GPU device path is ignored", func(t *testing.T) {
		dirDevice := filepath.Join(tmp, "nvidia0-dir")
		if err := os.MkdirAll(dirDevice, 0755); err != nil {
			t.Fatal(err)
		}
		_, getenv, setenv := makeFakeEnv(map[string]string{})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}
		cfg := gpuEnvConfig{
			gpuDevicePaths: []string{dirDevice},
			systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
			getenv:         getenv,
			setenv:         setenv,
		}

		configureGPUEnvironment(ctx, logger, cfg)
		if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
			t.Errorf("expected no warnings when GPU device path is a directory, got %v", warnings)
		}
	})
}
