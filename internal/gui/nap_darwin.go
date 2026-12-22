//go:build cgo

package gui

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#cgo LDFLAGS: -framework Foundation
#import <Foundation/Foundation.h>

static id activity;
static void preventAppNap(void) {
	activity = [[NSProcessInfo processInfo] beginActivityWithOptions:NSActivityUserInitiatedAllowingIdleSystemSleep reason:@"Downloading files"];
}
*/
import "C"

// macOS slows down apps without a window, which would slow down downloads.
func init() { C.preventAppNap() }
