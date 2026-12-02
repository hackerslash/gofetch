package downloader

// ponytail: free space unknown on Windows, so merges always keep parts until the end.
var freeBytes = func(string) (int64, bool) { return 0, false }
