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

package expansionx

import (
	"errors"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestGetAndSetRepositoryURL(t *testing.T) {
	tests := []struct {
		name    string
		newRepo string
		expRepo string
	}{
		{
			"correct URL",
			"http://new.repo.org",
			"http://new.repo.org",
		},
		{
			"correct URL https",
			"https://new.repo.org",
			"https://new.repo.org",
		},
		{
			"correct URL with trailing backslash",
			"http://new.repo.org/",
			"http://new.repo.org",
		},
		{
			"correct URL https with trailing backslash",
			"https://new.repo.org/",
			"https://new.repo.org",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			j := newJarGetter()
			err := j.setRepositoryURL(test.newRepo)
			if err != nil {
				t.Errorf("failed to set repository URL, got %v", err)
			}
			if got, want := j.getRepositoryURL(), test.expRepo; got != want {
				t.Errorf("getRepositoryURL() got %v, want %v", got, want)
			}
		})
	}
}

func TestGetAndSetRepositoryURL_bad(t *testing.T) {
	tests := []struct {
		name    string
		newRepo string
	}{
		{
			"no http",
			"new.maven.repo.com",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			j := newJarGetter()
			err := j.setRepositoryURL(test.newRepo)
			if err == nil {
				t.Errorf("setRepositoryURL(%v) succeeded when it should have failed", test.newRepo)
			}
			// Check that the failed Set call did not change the URL.
			if got, want := j.getRepositoryURL(), string(apacheRepository); got != want {
				t.Errorf("getRepositoryURL() got %v, want %v", got, want)
			}
		})
	}
}

func TestGetURLForBeamJar(t *testing.T) {
	tests := []struct {
		name        string
		target      string
		version     string
		expectedURL url
	}{
		{
			"base",
			":sdks:java:fake",
			"VERSION",
			"https://repo.maven.apache.org/maven2/org/apache/beam/beam-sdks-java-fake/VERSION/beam-sdks-java-fake-VERSION.jar",
		},
		{
			"versioned",
			":sdks:java:fake",
			"1.2.3",
			"https://repo.maven.apache.org/maven2/org/apache/beam/beam-sdks-java-fake/1.2.3/beam-sdks-java-fake-1.2.3.jar",
		},
	}
	for _, test := range tests {
		j := newJarGetter()
		madeURL, _ := j.getURLForBeamJar(test.target, test.version)
		if madeURL != test.expectedURL {
			t.Errorf("test %v failed: wanted URL %v, got %v", test.name, test.expectedURL, madeURL)
		}
	}
}

func TestDropEndOfGradleTarget(t *testing.T) {
	target := ":sdks:java:fake:runFake"
	expected := ":sdks:java:fake"
	returned := dropEndOfGradleTarget(target)
	if returned != expected {
		t.Errorf("wanted %v, got %v", expected, returned)
	}
}

func stubHomeLookups(t *testing.T, homeFn func() (string, error), userFn func() (*user.User, error)) {
	t.Helper()
	origHome := userHomeDir
	origUser := currentUser
	userHomeDir = homeFn
	currentUser = userFn
	t.Cleanup(func() {
		userHomeDir = origHome
		currentUser = origUser
	})
}

func TestNewJarGetter(t *testing.T) {
	stubHomeLookups(t,
		func() (string, error) {
			t.Error("newJarGetter() unexpectedly called userHomeDir")
			return "", errors.New("no home")
		},
		func() (*user.User, error) {
			t.Error("newJarGetter() unexpectedly called currentUser")
			return nil, errors.New("unknown user")
		},
	)

	j := newJarGetter()
	if j.repository != apacheRepository {
		t.Errorf("failed to get correct JAR repository: wanted %v, got %v", apacheRepository, j.repository)
	}
	if j.groupID != beamGroupID {
		t.Errorf("failed to get correct group ID: wanted %v, got %v", beamGroupID, j.groupID)
	}
	if j.jarCache != "" {
		t.Errorf("expected empty lazy jarCache, got %q", j.jarCache)
	}
}

func TestDefaultJarCacheDir(t *testing.T) {
	homeErr := errors.New("$HOME is not defined")
	userErr := errors.New("user: unknown userid 1000")
	relCache := filepath.FromSlash(jarCache[2:])

	tests := []struct {
		name           string
		homeDir        string
		homeErr        error
		usr            *user.User
		userErr        error
		wantDir        string
		wantErr        bool
		wantErrTargets []error
		wantErrSubstr  string
		wantUserCalled bool
	}{
		{
			name:           "uses os.UserHomeDir without calling user.Current",
			homeDir:        "/custom/home",
			userErr:        userErr,
			wantDir:        filepath.Join("/custom/home", relCache),
			wantUserCalled: false,
		},
		{
			name:           "falls back to user.Current when os.UserHomeDir fails",
			homeErr:        homeErr,
			usr:            &user.User{HomeDir: "/passwd/home"},
			wantDir:        filepath.Join("/passwd/home", relCache),
			wantUserCalled: true,
		},
		{
			name:           "falls back to user.Current when os.UserHomeDir returns empty",
			homeDir:        "",
			usr:            &user.User{HomeDir: "/passwd/home"},
			wantDir:        filepath.Join("/passwd/home", relCache),
			wantUserCalled: true,
		},
		{
			name:           "returns error when both lookups fail",
			homeErr:        homeErr,
			userErr:        userErr,
			wantErr:        true,
			wantErrTargets: []error{homeErr, userErr},
			wantUserCalled: true,
		},
		{
			name:           "returns error when os.UserHomeDir fails and user has empty HomeDir",
			homeErr:        homeErr,
			usr:            &user.User{HomeDir: ""},
			wantErr:        true,
			wantErrTargets: []error{homeErr},
			wantErrSubstr:  "current user has empty home directory",
			wantUserCalled: true,
		},
		{
			name:           "returns error when os.UserHomeDir returns empty and user.Current fails",
			homeDir:        "",
			userErr:        userErr,
			wantErr:        true,
			wantErrTargets: []error{userErr},
			wantUserCalled: true,
		},
		{
			name:           "returns error when os.UserHomeDir returns empty and user.Current returns nil user",
			homeDir:        "",
			usr:            nil,
			userErr:        nil,
			wantErr:        true,
			wantErrSubstr:  "current user has empty home directory",
			wantUserCalled: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			userCalled := false
			stubHomeLookups(t,
				func() (string, error) { return tc.homeDir, tc.homeErr },
				func() (*user.User, error) {
					userCalled = true
					return tc.usr, tc.userErr
				},
			)

			got, err := defaultJarCacheDir()
			if userCalled != tc.wantUserCalled {
				t.Errorf("currentUser called = %v, want %v", userCalled, tc.wantUserCalled)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("defaultJarCacheDir() error = %v, wantErr %v", err, tc.wantErr)
			}
			for _, target := range tc.wantErrTargets {
				if !errors.Is(err, target) {
					t.Errorf("defaultJarCacheDir() error = %v, want errors.Is(%v)", err, target)
				}
			}
			if tc.wantErrSubstr != "" && !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Errorf("defaultJarCacheDir() error = %q, want substring %q", err.Error(), tc.wantErrSubstr)
			}
			if !tc.wantErr && got != tc.wantDir {
				t.Errorf("defaultJarCacheDir() = %q, want %q", got, tc.wantDir)
			}
		})
	}
}

func TestDefaultJarCacheDir_envHome(t *testing.T) {
	homeEnv := "HOME"
	if runtime.GOOS == "windows" {
		homeEnv = "USERPROFILE"
	}
	tmpHome := t.TempDir()
	t.Setenv(homeEnv, tmpHome)

	got, err := defaultJarCacheDir()
	if err != nil {
		t.Fatalf("defaultJarCacheDir() returned unexpected error: %v", err)
	}
	want := filepath.Join(tmpHome, jarCache[2:])
	if got != want {
		t.Errorf("defaultJarCacheDir() = %q, want %q", got, want)
	}
}

func TestJarCacheLookupError(t *testing.T) {
	homeErr := errors.New("$HOME is not defined")
	userErr := errors.New("user: unknown userid 1000")
	stubHomeLookups(t,
		func() (string, error) { return "", homeErr },
		func() (*user.User, error) { return nil, userErr },
	)

	t.Run("GetBeamJar", func(t *testing.T) {
		_, err := GetBeamJar(":sdks:java:fake:runJar", "1.2.3")
		if !errors.Is(err, homeErr) || !errors.Is(err, userErr) {
			t.Errorf("GetBeamJar() error = %v, want errors wrapping %v and %v", err, homeErr, userErr)
		}
	})

	t.Run("getLocalJar", func(t *testing.T) {
		_, err := getLocalJar("https://example.com/test.jar")
		if !errors.Is(err, homeErr) || !errors.Is(err, userErr) {
			t.Errorf("getLocalJar() error = %v, want errors wrapping %v and %v", err, homeErr, userErr)
		}
	})

	t.Run("MakeJar", func(t *testing.T) {
		_, err := MakeJar("main.jar", "extra.jar")
		if !errors.Is(err, homeErr) || !errors.Is(err, userErr) {
			t.Errorf("MakeJar() error = %v, want errors wrapping %v and %v", err, homeErr, userErr)
		}
	})

	t.Run("explicit jarCache override bypasses lookup", func(t *testing.T) {
		d := t.TempDir()
		j := newJarGetter()
		j.jarCache = d
		jarPath := filepath.Join(d, "beam-sdks-java-fake-1.2.3.jar")
		if err := os.WriteFile(jarPath, nil, 0600); err != nil {
			t.Fatalf("failed to create cached jar: %v", err)
		}
		got, err := j.getJar(":sdks:java:fake:runJar", "1.2.3")
		if err != nil {
			t.Fatalf("getJar() returned unexpected error: %v", err)
		}
		if got != jarPath {
			t.Errorf("getJar() = %q, want %q", got, jarPath)
		}
	})
}

func makeTempDir(t *testing.T) string {
	d, err := os.MkdirTemp(os.Getenv("TEST_TMPDIR"), "expansionx-*")
	if err != nil {
		t.Fatalf("failed to make temp directory, got %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func TestJarExists(t *testing.T) {
	d := makeTempDir(t)

	tmpFile, err := os.CreateTemp(d, "expansion-*.jar")
	if err != nil {
		t.Fatalf("failed to make temp file, got %v", err)
	}

	if !jarExists(tmpFile.Name()) {
		t.Errorf("jarExists returned unexpected value for path %v, wanted true, got false", tmpFile.Name())
	}
}

func TestJarExists_bad(t *testing.T) {
	d := makeTempDir(t)

	fakePath := filepath.Join(d, "not-a-file.jar")

	if jarExists(fakePath) {
		t.Errorf("jarExists returned unexpected value for path %v, wanted false, got true", fakePath)
	}
}

func getGeneratedNumberInFile(fileName, jarPrefix string) string {
	tmpFileNameSplit := strings.Split(fileName, string(filepath.Separator))
	tmpFileName := tmpFileNameSplit[len(tmpFileNameSplit)-1]
	numSuffix := strings.TrimPrefix(tmpFileName, jarPrefix)
	return strings.TrimSuffix(numSuffix, ".jar")
}

func TestGetJar_present(t *testing.T) {
	d := makeTempDir(t)

	j := newJarGetter()
	j.jarCache = d

	gradleTarget := ":sdks:java:fake:fakeJar"

	jarName := "beam-sdks-java-fake-"

	tmpFile, err := os.CreateTemp(d, jarName+"*.jar")
	if err != nil {
		t.Fatalf("failed to create temp JAR file, got %v", err)
	}

	genNumber := getGeneratedNumberInFile(tmpFile.Name(), jarName)

	fullJarName := jarName + genNumber + ".jar"
	expJarPath := filepath.Join(d, fullJarName)

	jarPath, err := j.getJar(gradleTarget, genNumber)
	if err != nil {
		t.Errorf("getJar returned error when it should have succeeded, got %v", err)
	}
	if jarPath != expJarPath {
		t.Errorf("Jar path mismatch: wanted %v, got %v", expJarPath, jarPath)
	}
}

func TestGetJar_dev(t *testing.T) {
	gradleTarget := ":sdks:java:jake:runJar"
	_, err := GetBeamJar(gradleTarget, "1.2.3.dev")
	if err == nil {
		t.Fatal("GetBeamJar succeeded when it should have failed")
	}
	if !strings.Contains(err.Error(), gradleTarget) {
		t.Errorf("error message does not contain gradle command %v for user, got message: %v", gradleTarget, err)
	}
}

func TestGetPythonVersion(t *testing.T) {
	tests := []struct {
		name        string
		PYTHON_PATH string
	}{
		{
			name:        "PYTHON_PATH set",
			PYTHON_PATH: "/bin/python",
		},
		{
			name:        "PYTHON_PATH not set",
			PYTHON_PATH: "",
		},
	}

	for _, test := range tests {
		if test.PYTHON_PATH != "" {
			os.Setenv("PYTHON_PATH", test.PYTHON_PATH)
		}
		pythonVersion, err := GetPythonVersion()
		if err != nil {
			t.Errorf("python installation not found: %v, when PYTHON_PATH=%v", err, test.PYTHON_PATH)
		}
		if test.PYTHON_PATH != "" && pythonVersion != test.PYTHON_PATH {
			t.Errorf("incorrect PYTHON_PATH, want: %v, got: %v", test.PYTHON_PATH, pythonVersion)
		}
		if test.PYTHON_PATH != "" {
			os.Unsetenv(test.PYTHON_PATH)
		}
	}
}

func TestValidatePath(t *testing.T) {
	dest := filepath.Clean("/tmp/cache")
	tests := []struct {
		name     string
		filename string
		wantErr  bool
	}{
		{"valid simple file", "Foo.class", false},
		{"valid nested file", "org/apache/beam/Foo.class", false},
		{"valid directory entry", "META-INF/", false},
		{"valid current directory entry", "./", false},
		{"valid double dots in filename", "Foo..Bar.class", false},
		{"traversal attack", "../../etc/passwd", true},
		{"partial directory prefix attack", "../cache_evil/evil.sh", true},
		{"parent directory traversal", "..", true},
		{"nested traversal attack", "foo/bar/../../../etc/passwd", true},
		{"absolute path attack", "/etc/passwd", true},
		{"empty path", "", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := validatePath(dest, tc.filename)
			if (err != nil) != tc.wantErr {
				t.Errorf("validatePath(%q, %q) error = %v, wantErr %v", dest, tc.filename, err, tc.wantErr)
			}
		})
	}
}
