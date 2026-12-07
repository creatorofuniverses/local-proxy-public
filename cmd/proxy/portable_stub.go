//go:build !portable

package main

import (
	"context"
	"errors"
)

// runPortableCmd is the default build's placeholder for 'proxy portable'.
func runPortableCmd(context.Context, []string) error {
	return errors.New("this binary was built without portable mode; build it with scripts/build-portable.sh")
}
