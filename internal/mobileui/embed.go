package mobileui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var embeddedDist embed.FS

func distFS() fs.FS {
	sub, err := fs.Sub(embeddedDist, "dist")
	if err != nil {
		panic("mobileui: missing embedded dist filesystem: " + err.Error())
	}
	return sub
}
