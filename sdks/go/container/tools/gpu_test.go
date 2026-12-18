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
	"strings"
	"testing"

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
		ldSoConfFilename: "beam-nvidia.conf",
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
	binDir := filepath.Join(tmp, "nvidia", "bin")
	ldSoConfDir := filepath.Join(tmp, "ld.so.conf.d")
	devFile := filepath.Join(tmp, "nvidia0")

	for _, d := range []string{lib64Dir, binDir, ldSoConfDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(lib64Dir, cudaDriverLib), []byte("stub"), 0644); err != nil {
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
	var ldconfigCalls [][]string
	catcher := &logCatcher{}
	logger := &Logger{client: catcher}

	cfg := gpuEnvConfig{
		driverLibDirs:    []string{lib64Dir, filepath.Join(tmp, "nvidia", "lib")},
		driverBinDirs:    []string{binDir},
		gpuDevicePaths:   []string{devFile},
		systemLibDirs:    []string{filepath.Join(tmp, "syslib")},
		ldSoConfDir:      ldSoConfDir,
		ldSoConfFilename: "beam-nvidia.conf",
		getenv:           getenv,
		setenv:           setenv,
		runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
			ldconfigCalls = append(ldconfigCalls, args)
			return nil, nil
		},
	}

	configureGPUEnvironment(ctx, logger, cfg)

	wantLD := "/usr/local/cuda/lib64" + string(os.PathListSeparator) + lib64Dir
	if got := env[ldLibraryPathEnv]; got != wantLD {
		t.Errorf("LD_LIBRARY_PATH = %q, want %q", got, wantLD)
	}
	wantPath := "/usr/local/bin:/usr/bin" + string(os.PathListSeparator) + binDir
	if got := env[pathEnv]; got != wantPath {
		t.Errorf("PATH = %q, want %q", got, wantPath)
	}

	confBytes, err := os.ReadFile(filepath.Join(ldSoConfDir, "beam-nvidia.conf"))
	if err != nil {
		t.Fatalf("expected beam-nvidia.conf to be written: %v", err)
	}
	if got, want := string(confBytes), lib64Dir+"\n"; got != want {
		t.Errorf("beam-nvidia.conf = %q, want %q", got, want)
	}
	if len(ldconfigCalls) != 1 || len(ldconfigCalls[0]) != 0 {
		t.Errorf("expected one ldconfig refresh call with no args, got %v", ldconfigCalls)
	}
	if warnings := warningsFromCatcher(catcher); len(warnings) > 0 {
		t.Errorf("expected no warnings when libcuda.so.1 is present, got %v", warnings)
	}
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

func TestConfigureGPUEnvironment_LdconfigFailureDoesNotBlockEnvUpdate(t *testing.T) {
	ctx := context.Background()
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
		ldSoConfFilename: "beam-nvidia.conf",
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
}

func TestConfigureGPUEnvironment_WarnsWhenGPUAttachedButLibcudaMissing(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	devFile := filepath.Join(tmp, "nvidia0")
	if err := os.WriteFile(devFile, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	_, getenv, setenv := makeFakeEnv(map[string]string{
		ldLibraryPathEnv: "/usr/local/cuda/lib64",
	})
	catcher := &logCatcher{}
	logger := &Logger{client: catcher}

	cfg := gpuEnvConfig{
		driverLibDirs:  []string{filepath.Join(tmp, "missing")},
		gpuDevicePaths: []string{devFile},
		systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
		getenv:         getenv,
		setenv:         setenv,
		runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
			return []byte("libc.so.6 (libc6,x86-64) => /lib/x86_64-linux-gnu/libc.so.6\n"), nil
		},
	}

	configureGPUEnvironment(ctx, logger, cfg)

	warnings := warningsFromCatcher(catcher)
	if len(warnings) != 1 {
		t.Fatalf("expected 1 warning, got %d: %v", len(warnings), warnings)
	}
	if !strings.Contains(warnings[0], cudaDriverLib) || !strings.Contains(warnings[0], ldLibraryPathEnv) {
		t.Errorf("unexpected warning message: %q", warnings[0])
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
		_, getenv, setenv := makeFakeEnv(map[string]string{})
		catcher := &logCatcher{}
		logger := &Logger{client: catcher}
		cfg := gpuEnvConfig{
			gpuDevicePaths: []string{devFile},
			systemLibDirs:  []string{filepath.Join(tmp, "empty-syslib")},
			getenv:         getenv,
			setenv:         setenv,
			runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
				return []byte("\tlibcuda.so.1 (libc6,x86-64) => /usr/local/nvidia/lib64/libcuda.so.1\n"), nil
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
}
