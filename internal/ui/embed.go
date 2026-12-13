package ui

import (
	"embed"
	"io/fs"
)

//go:embed all:static
var embeddedStaticFS embed.FS

func defaultStaticFS() fs.FS {
	sub, err := fs.Sub(embeddedStaticFS, "static")
	if err != nil {
		panic(err)
	}
	return sub
}
