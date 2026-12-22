//go:build !linux && !darwin

package main

import (
	"context"
	"io"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func (codeOptions) run(context.Context, api.Options, ports.SessionID, string, io.Writer) error {
	return ports.ErrConfig
}
