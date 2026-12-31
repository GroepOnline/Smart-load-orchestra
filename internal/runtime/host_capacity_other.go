//go:build !unix

package runtime

import "errors"

func statfsAvailableBytes(string) (int64, error) {
	return 0, errors.New("disk capacity probing requires a unix host")
}
