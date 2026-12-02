package downloader

import (
	"path/filepath"
	"strings"
)

// ponytail: free space unknown on Windows, so merges always keep parts until the end.
var freeBytes = func(string) (int64, bool) { return 0, false }

var sameVolume = func(a, b string) bool {
	return strings.EqualFold(filepath.VolumeName(a), filepath.VolumeName(b))
}
