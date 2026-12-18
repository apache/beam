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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const (
	ldLibraryPathEnv = "LD_LIBRARY_PATH"
	pathEnv          = "PATH"
	cudaDriverLib    = "libcuda.so.1"
)

var defaultLdconfigFallbackPaths = []string{
	"/sbin/ldconfig",
	"/usr/sbin/ldconfig",
}

type gpuEnvConfig struct {
	driverLibDirs    []string
	driverBinDirs    []string
	gpuDevicePaths   []string
	systemLibDirs    []string
	ldSoConfDir      string
	ldSoConfFilename string
	ldconfigLockPath string
	getenv           func(string) string
	setenv           func(string, string) error
	runLdconfig      func(ctx context.Context, args ...string) ([]byte, error)
}

func defaultGPUEnvConfig() gpuEnvConfig {
	return gpuEnvConfig{
		driverLibDirs: []string{
			"/usr/local/nvidia/lib64",
			"/usr/local/nvidia/lib",
		},
		driverBinDirs: []string{
			"/usr/local/nvidia/bin",
		},
		gpuDevicePaths: []string{
			"/dev/nvidia0",
			"/dev/nvidiactl",
		},
		systemLibDirs: []string{
			"/lib",
			"/lib64",
			"/usr/lib",
			"/usr/lib64",
			"/usr/lib/x86_64-linux-gnu",
			"/usr/lib/aarch64-linux-gnu",
		},
		ldSoConfDir:      "/etc/ld.so.conf.d",
		ldSoConfFilename: "zz-beam-nvidia.conf",
		ldconfigLockPath: "/etc/ld.so.conf.d/.beam-nvidia.lock",
		getenv:           os.Getenv,
		setenv:           os.Setenv,
		runLdconfig: func(ctx context.Context, args ...string) ([]byte, error) {
			bin, err := findLdconfigPath(exec.LookPath, defaultLdconfigFallbackPaths)
			if err != nil {
				return nil, err
			}
			return exec.CommandContext(ctx, bin, args...).CombinedOutput()
		},
	}
}

func findLdconfigPath(lookPath func(string) (string, error), fallbackPaths []string) (string, error) {
	if lookPath != nil {
		if path, err := lookPath("ldconfig"); err == nil {
			return path, nil
		}
	}
	for _, p := range fallbackPaths {
		if nonDirExists(p) {
			return p, nil
		}
	}
	return "", fmt.Errorf("ldconfig not found in PATH or fallback locations %v", fallbackPaths)
}

// ConfigureGPUEnvironment makes runtime-mounted NVIDIA GPU driver libraries
// (such as /usr/local/nvidia/lib64) and binaries discoverable without
// overwriting existing container environment variables or shadowing
// higher-precedence linker entries (such as CUDA Forward Compatibility in
// /etc/ld.so.conf.d/). It prefers registering driver library directories via
// /etc/ld.so.conf.d/zz-beam-nvidia.conf and ldconfig, falling back to
// appending to LD_LIBRARY_PATH only when ldconfig cache updates are not
// possible and libcuda.so.1 is not already cached. It also logs a warning if
// GPU devices are detected in the container but libcuda.so.1 cannot be
// resolved.
func ConfigureGPUEnvironment(ctx context.Context, logger *Logger) {
	configureGPUEnvironment(ctx, logger, defaultGPUEnvConfig())
}

func configureGPUEnvironment(ctx context.Context, logger *Logger, cfg gpuEnvConfig) {
	activeLibDirs := nonEmptyDirs(cfg.driverLibDirs)
	activeBinDirs := nonEmptyDirs(cfg.driverBinDirs)

	if len(activeLibDirs) > 0 {
		if !updateLdconfigCache(ctx, logger, cfg, activeLibDirs) {
			if isCudaDriverCachedInLdconfig(ctx, cfg) {
				logPrintf(ctx, logger, "Skipping %s update because %s is already resolved by ldconfig cache", ldLibraryPathEnv, cudaDriverLib)
			} else if updated, added := appendUniquePaths(cfg.getenv(ldLibraryPathEnv), activeLibDirs); len(added) > 0 {
				if err := cfg.setenv(ldLibraryPathEnv, updated); err != nil {
					logPrintf(ctx, logger, "Failed to update %s for GPU driver libraries: %v", ldLibraryPathEnv, err)
				} else {
					logPrintf(ctx, logger, "Appended GPU driver library paths %v to %s", added, ldLibraryPathEnv)
				}
			}
		}
	}

	if len(activeBinDirs) > 0 {
		if updated, added := appendUniquePaths(cfg.getenv(pathEnv), activeBinDirs); len(added) > 0 {
			if err := cfg.setenv(pathEnv, updated); err != nil {
				logPrintf(ctx, logger, "Failed to update %s for GPU driver binaries: %v", pathEnv, err)
			} else {
				logPrintf(ctx, logger, "Appended GPU driver binary paths %v to %s", added, pathEnv)
			}
		}
	}

	if hasGPUDevice(cfg.gpuDevicePaths) {
		ldPath := cfg.getenv(ldLibraryPathEnv)
		if !isCudaDriverResolvable(ctx, cfg, ldPath) {
			logWarnf(ctx, logger,
				"GPU device detected in container, but %s was not found in %s (%q), standard system library paths, or ldconfig cache. "+
					"GPU frameworks (such as ONNX Runtime, PyTorch, or TensorFlow) may fail to use the GPU or silently fall back to CPU. "+
					"Ensure NVIDIA GPU drivers are mounted (for example at /usr/local/nvidia/lib64) and included in %s or /etc/ld.so.conf.d/.",
				cudaDriverLib, ldLibraryPathEnv, ldPath, ldLibraryPathEnv)
		}
	}
}

func nonEmptyDirs(dirs []string) []string {
	var result []string
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err == nil && len(entries) > 0 {
			result = append(result, dir)
		}
	}
	return result
}

func appendUniquePaths(existing string, candidates []string) (string, []string) {
	sep := string(os.PathListSeparator)
	var parts []string
	seen := make(map[string]struct{})
	for _, p := range strings.Split(existing, sep) {
		if p == "" {
			continue
		}
		clean := filepath.Clean(p)
		if _, ok := seen[clean]; !ok {
			seen[clean] = struct{}{}
			parts = append(parts, p)
		}
	}

	var added []string
	for _, c := range candidates {
		clean := filepath.Clean(c)
		if _, ok := seen[clean]; !ok {
			seen[clean] = struct{}{}
			parts = append(parts, c)
			added = append(added, c)
		}
	}
	return strings.Join(parts, sep), added
}

func updateLdconfigCache(ctx context.Context, logger *Logger, cfg gpuEnvConfig, libDirs []string) bool {
	if cfg.ldSoConfDir == "" || cfg.runLdconfig == nil {
		return false
	}
	info, err := os.Stat(cfg.ldSoConfDir)
	if err != nil || !info.IsDir() {
		return false
	}

	if cfg.ldconfigLockPath != "" {
		unlock, err := acquireFileLock(cfg.ldconfigLockPath)
		if err != nil {
			logPrintf(ctx, logger, "Skipping ldconfig update (unable to acquire lock %s): %v", cfg.ldconfigLockPath, err)
			return false
		}
		defer unlock()
	}

	confPath := filepath.Join(cfg.ldSoConfDir, cfg.ldSoConfFilename)
	content := []byte(strings.Join(libDirs, "\n") + "\n")
	existing, readErr := os.ReadFile(confPath)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		logPrintf(ctx, logger, "Skipping ldconfig update (unable to read %s): %v", confPath, readErr)
		return false
	}
	hadExisting := readErr == nil
	confMatches := hadExisting && bytes.Equal(existing, content)
	if confMatches && isLibDirsIndexedInLdconfig(ctx, cfg, libDirs) {
		return true
	}

	rollbackConf := func() {
		if !confMatches {
			if hadExisting {
				_ = writeFileAtomically(cfg.ldSoConfDir, confPath, existing, 0644)
			} else {
				_ = os.Remove(confPath)
			}
		}
	}

	if !confMatches {
		if err := writeFileAtomically(cfg.ldSoConfDir, confPath, content, 0644); err != nil {
			logPrintf(ctx, logger, "Skipping ldconfig update (unable to write %s): %v", confPath, err)
			return false
		}
	}
	if output, err := cfg.runLdconfig(ctx); err != nil {
		logPrintf(ctx, logger, "Skipping ldconfig cache refresh (ldconfig failed: %v, output: %s)", err, strings.TrimSpace(string(output)))
		rollbackConf()
		return false
	}
	if !isLibDirsIndexedInLdconfig(ctx, cfg, libDirs) {
		logPrintf(ctx, logger, "Skipping ldconfig cache refresh (ldconfig -p did not index %v)", libDirs)
		rollbackConf()
		if !confMatches {
			_, _ = cfg.runLdconfig(ctx)
		}
		return false
	}
	logPrintf(ctx, logger, "Updated ldconfig cache with GPU driver library paths %v", libDirs)
	return true
}

func isLibDirsIndexedInLdconfig(ctx context.Context, cfg gpuEnvConfig, libDirs []string) bool {
	if cfg.runLdconfig == nil {
		return false
	}
	output, err := cfg.runLdconfig(ctx, "-p")
	if err != nil {
		return false
	}
	if dirsContainFile(libDirs, cudaDriverLib) {
		return ldconfigOutputHasLibraryInDirs(string(output), cudaDriverLib, libDirs)
	}
	return ldconfigOutputHasDirEntry(string(output), libDirs)
}

func dirsContainFile(dirs []string, filename string) bool {
	for _, dir := range dirs {
		if nonDirExists(filepath.Join(dir, filename)) {
			return true
		}
	}
	return false
}

func writeFileAtomically(dir, destPath string, content []byte, perm os.FileMode) error {
	// Omit the .conf suffix on the temp file so ldconfig's *.conf glob ignores it.
	tmpFile, err := os.CreateTemp(dir, ".beam-nvidia.tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(content); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Chmod(perm); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func hasGPUDevice(devicePaths []string) bool {
	for _, p := range devicePaths {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

func isCudaDriverResolvable(ctx context.Context, cfg gpuEnvConfig, ldLibraryPath string) bool {
	sep := string(os.PathListSeparator)
	for _, dir := range strings.Split(ldLibraryPath, sep) {
		if dir == "" {
			continue
		}
		if nonDirExists(filepath.Join(dir, cudaDriverLib)) {
			return true
		}
	}
	for _, dir := range cfg.systemLibDirs {
		if nonDirExists(filepath.Join(dir, cudaDriverLib)) {
			return true
		}
	}
	return isCudaDriverCachedInLdconfig(ctx, cfg)
}

func isCudaDriverCachedInLdconfig(ctx context.Context, cfg gpuEnvConfig) bool {
	if cfg.runLdconfig == nil {
		return false
	}
	output, err := cfg.runLdconfig(ctx, "-p")
	return err == nil && ldconfigOutputHasLibrary(string(output), cudaDriverLib)
}

func ldconfigOutputHasLibrary(output, libName string) bool {
	return ldconfigOutputHasLibraryInDirs(output, libName, nil)
}

func ldconfigOutputHasLibraryInDirs(output, libName string, dirs []string) bool {
	allowedDirs := cleanDirSet(dirs)
	prefix := libName + " "
	for _, line := range strings.Split(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, prefix) {
			continue
		}
		target := parseLdconfigTarget(trimmed)
		if target == "" {
			continue
		}
		if len(allowedDirs) > 0 {
			if _, ok := allowedDirs[filepath.Clean(filepath.Dir(target))]; !ok {
				continue
			}
		}
		if nonDirExists(target) {
			return true
		}
	}
	return false
}

func ldconfigOutputHasDirEntry(output string, dirs []string) bool {
	allowedDirs := cleanDirSet(dirs)
	if len(allowedDirs) == 0 {
		return false
	}
	for _, line := range strings.Split(output, "\n") {
		target := parseLdconfigTarget(strings.TrimSpace(line))
		if target == "" {
			continue
		}
		if _, ok := allowedDirs[filepath.Clean(filepath.Dir(target))]; !ok {
			continue
		}
		if nonDirExists(target) {
			return true
		}
	}
	return false
}

func nonDirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func parseLdconfigTarget(trimmedLine string) string {
	_, target, ok := strings.Cut(trimmedLine, " => ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(target)
}

func cleanDirSet(dirs []string) map[string]struct{} {
	if len(dirs) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(dirs))
	for _, d := range dirs {
		set[filepath.Clean(d)] = struct{}{}
	}
	return set
}

func logPrintf(ctx context.Context, logger *Logger, format string, args ...any) {
	if logger != nil {
		logger.Printf(ctx, format, args...)
	}
}

func logWarnf(ctx context.Context, logger *Logger, format string, args ...any) {
	if logger != nil {
		logger.Warnf(ctx, format, args...)
	}
}
