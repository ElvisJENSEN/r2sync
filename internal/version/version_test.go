package version

import "testing"

func TestCompareSemVerAndNormalizeRepo(t *testing.T) {
	if Version != "v1.1.0" {
		t.Fatalf("expected default Version %q, got %q", "v1.1.0", Version)
	}
	if DefaultGitHubRepo != "ElvisJENSEN/r2sync" {
		t.Fatalf("expected DefaultGitHubRepo %q, got %q", "ElvisJENSEN/r2sync", DefaultGitHubRepo)
	}
	if got := DisplayVersion(); got != "v1.1.0" {
		t.Fatalf("expected DisplayVersion() %q, got %q", "v1.1.0", got)
	}

	origVersion := Version
	t.Cleanup(func() { Version = origVersion })
	displayCases := []struct {
		ver  string
		want string
	}{
		{"v1.2.3", "v1.2.3"},
		{"V1.2.3", "v1.2.3"},
		{"1.2.3", "v1.2.3"},
		{"  1.2.3  ", "v1.2.3"},
		{"", "v1.1.0"},
		{"dev", "dev"},
	}
	for _, tc := range displayCases {
		Version = tc.ver
		if got := DisplayVersion(); got != tc.want {
			t.Errorf("DisplayVersion() with Version=%q = %q, want %q", tc.ver, got, tc.want)
		}
	}
	Version = origVersion

	semverCases := []struct {
		a, b    string
		want    int
		wantErr bool
	}{
		{"v1.2.0", "v1.1.0", 1, false},
		{"1.1.0", "v1.1.0", 0, false},
		{"v1.1.0-rc.1", "v1.1.0", -1, false},
		{"v1.1.0", "v1.1.0-rc.1", 1, false},
		{"v1.1.0-rc.2", "v1.1.0-rc.10", -1, false},
		{"v1.1.0-alpha", "v1.1.0-1", 1, false},
		{"v1.1.0-alpha", "v1.1.0-alpha.1", -1, false},
		{"v1.1.0+build.1", "v1.1.0+build.2", 0, false},
		{"v1.10.0", "v1.2.0", 1, false},
		{"v2.0.0", "v1.99.99", 1, false},
		{"V1.1.0", "1.1.0", 0, false},
		{"", "v1.0.0", 0, true},
		{"v1.2", "v1.2.0", 0, true},
		{"v1.2.x", "v1.2.0", 0, true},
		{"v1.2.3-", "v1.2.3", 0, true},
		{"v1.2.3+", "v1.2.3", 0, true},
		{"v1.-2.3", "v1.2.3", 0, true},
		{"not-a-version", "v1.0.0", 0, true},
	}
	for _, tc := range semverCases {
		got, err := CompareSemVer(tc.a, tc.b)
		if tc.wantErr {
			if err == nil {
				t.Errorf("CompareSemVer(%q, %q) expected error, got %d", tc.a, tc.b, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("CompareSemVer(%q, %q) unexpected error: %v", tc.a, tc.b, err)
			continue
		}
		if got != tc.want {
			t.Errorf("CompareSemVer(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}

	repoCases := []struct {
		raw  string
		want string
	}{
		{"", "ElvisJENSEN/r2sync"},
		{"   ", "ElvisJENSEN/r2sync"},
		{"https://github.com/ElvisJENSEN/r2sync.git/", "ElvisJENSEN/r2sync"},
		{"http://github.com/ElvisJENSEN/r2sync", "ElvisJENSEN/r2sync"},
		{"https://www.github.com/ElvisJENSEN/r2sync?tab=readme", "ElvisJENSEN/r2sync"},
		{"github.com/ElvisJENSEN/r2sync.git", "ElvisJENSEN/r2sync"},
		{"foo/bar", "foo/bar"},
		{"/foo/bar/", "foo/bar"},
		{"foo/bar.git", "foo/bar"},
		{"https://example.com/a", "ElvisJENSEN/r2sync"},
		{"https://example.com/foo/bar", "ElvisJENSEN/r2sync"},
		{"foo", "ElvisJENSEN/r2sync"},
		{"foo/bar/baz", "ElvisJENSEN/r2sync"},
		{"../bar", "ElvisJENSEN/r2sync"},
		{"foo/..", "ElvisJENSEN/r2sync"},
		{"bad repo/name", "ElvisJENSEN/r2sync"},
	}
	for _, tc := range repoCases {
		if got := NormalizeGitHubRepo(tc.raw); got != tc.want {
			t.Errorf("NormalizeGitHubRepo(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}
