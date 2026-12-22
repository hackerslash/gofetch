//go:build darwin && !cgo

package gui

import (
	"context"
	"errors"
	"io"
)

func Tray(context.Context, string, bool, bool, io.Writer) error {
	return errors.New("this gofetch was built without menu bar support, rebuild it with CGO_ENABLED=1")
}
