package version

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Build-time linkable metadata (overridden via -ldflags "-X syncfiles/internal/version.*=...").
var (
	Version           = "v1.1.0"
	Commit            = ""
	BuildTime         = ""
	DefaultGitHubRepo = "ElvisJENSEN/r2sync"
)

const fallbackVersion = "v1.1.0"

// DisplayVersion returns the normalized human-readable application version string.
func DisplayVersion() string {
	v := strings.TrimSpace(Version)
	if v == "" {
		return fallbackVersion
	}
	if (strings.HasPrefix(v, "v") || strings.HasPrefix(v, "V")) && len(v) > 1 && isASCIIDigit(v[1]) {
		return "v" + v[1:]
	}
	if isASCIIDigit(v[0]) {
		return "v" + v
	}
	return v
}

type parsedSemVer struct {
	major      uint64
	minor      uint64
	patch      uint64
	prerelease []string
}

// CompareSemVer compares two SemVer 2.0 version strings (with optional leading "v"/"V").
// It returns -1 if a < b, 0 if a == b, and 1 if a > b.
func CompareSemVer(a, b string) (int, error) {
	pa, err := parseSemVer(a)
	if err != nil {
		return 0, fmt.Errorf("invalid version %q: %w", a, err)
	}
	pb, err := parseSemVer(b)
	if err != nil {
		return 0, fmt.Errorf("invalid version %q: %w", b, err)
	}

	if pa.major != pb.major {
		return cmpUint64(pa.major, pb.major), nil
	}
	if pa.minor != pb.minor {
		return cmpUint64(pa.minor, pb.minor), nil
	}
	if pa.patch != pb.patch {
		return cmpUint64(pa.patch, pb.patch), nil
	}

	lenA := len(pa.prerelease)
	lenB := len(pb.prerelease)
	if lenA == 0 && lenB == 0 {
		return 0, nil
	}
	if lenA == 0 {
		return 1, nil
	}
	if lenB == 0 {
		return -1, nil
	}

	minLen := lenA
	if lenB < minLen {
		minLen = lenB
	}
	for i := 0; i < minLen; i++ {
		if cmp := comparePrereleaseIdent(pa.prerelease[i], pb.prerelease[i]); cmp != 0 {
			return cmp, nil
		}
	}
	return cmpInt(lenA, lenB), nil
}

// NormalizeGitHubRepo canonicalizes a GitHub repository specifier or URL into "owner/repo".
// Invalid or empty inputs fall back to DefaultGitHubRepo.
func NormalizeGitHubRepo(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DefaultGitHubRepo
	}

	lower := strings.ToLower(s)
	switch {
	case strings.Contains(s, "://"):
		u, err := url.Parse(s)
		if err != nil || u.Opaque != "" {
			return DefaultGitHubRepo
		}
		host := strings.ToLower(u.Hostname())
		if host != "github.com" && host != "www.github.com" {
			return DefaultGitHubRepo
		}
		s = u.Path
	case strings.HasPrefix(lower, "github.com/"):
		s = s[len("github.com/"):]
	case strings.HasPrefix(lower, "www.github.com/"):
		s = s[len("www.github.com/"):]
	case strings.HasPrefix(lower, "git@github.com:"):
		s = s[len("git@github.com:"):]
	}

	s = strings.Trim(s, "/")
	if strings.HasSuffix(strings.ToLower(s), ".git") {
		s = s[:len(s)-len(".git")]
	}
	s = strings.Trim(s, "/")

	parts := strings.Split(s, "/")
	if len(parts) != 2 {
		return DefaultGitHubRepo
	}
	if !isValidGitHubSegment(parts[0]) || !isValidGitHubSegment(parts[1]) {
		return DefaultGitHubRepo
	}
	return parts[0] + "/" + parts[1]
}

func parseSemVer(raw string) (parsedSemVer, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return parsedSemVer{}, fmt.Errorf("empty version string")
	}
	if strings.HasPrefix(s, "v") || strings.HasPrefix(s, "V") {
		s = s[1:]
	}
	if s == "" {
		return parsedSemVer{}, fmt.Errorf("missing numeric version")
	}

	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		build := s[idx+1:]
		if build == "" {
			return parsedSemVer{}, fmt.Errorf("empty build metadata")
		}
		for _, part := range strings.Split(build, ".") {
			if !isValidSemVerIdent(part) {
				return parsedSemVer{}, fmt.Errorf("invalid build metadata identifier %q", part)
			}
		}
		s = s[:idx]
	}

	var pre []string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		preStr := s[idx+1:]
		if preStr == "" {
			return parsedSemVer{}, fmt.Errorf("empty prerelease identifier")
		}
		pre = strings.Split(preStr, ".")
		for _, part := range pre {
			if !isValidSemVerIdent(part) {
				return parsedSemVer{}, fmt.Errorf("invalid prerelease identifier %q", part)
			}
		}
		s = s[:idx]
	}

	core := strings.Split(s, ".")
	if len(core) != 3 {
		return parsedSemVer{}, fmt.Errorf("expected major.minor.patch")
	}
	nums := [3]uint64{}
	for i, part := range core {
		if !isAllASCIIDigits(part) {
			return parsedSemVer{}, fmt.Errorf("non-numeric core component %q", part)
		}
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return parsedSemVer{}, fmt.Errorf("core component %q out of range: %w", part, err)
		}
		nums[i] = n
	}

	return parsedSemVer{
		major:      nums[0],
		minor:      nums[1],
		patch:      nums[2],
		prerelease: pre,
	}, nil
}

func comparePrereleaseIdent(a, b string) int {
	aNum := isAllASCIIDigits(a)
	bNum := isAllASCIIDigits(b)
	switch {
	case aNum && bNum:
		ta := strings.TrimLeft(a, "0")
		tb := strings.TrimLeft(b, "0")
		if len(ta) != len(tb) {
			return cmpInt(len(ta), len(tb))
		}
		return strings.Compare(ta, tb)
	case aNum:
		return -1
	case bNum:
		return 1
	default:
		return strings.Compare(a, b)
	}
}

func isValidSemVerIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '-') {
			return false
		}
	}
	return true
}

func isValidGitHubSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isASCIIDigit(s[i]) {
			return false
		}
	}
	return true
}

func cmpUint64(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
