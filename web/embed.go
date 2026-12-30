// Package web embeds the dashboard so the binary is self-contained.
package web

import (
	"bytes"
	_ "embed"
	"fmt"
)

//go:embed index.html
var Index []byte

var marker = []byte("<!--SOAT_DATA-->")

// Static returns the dashboard with one run baked in: a single HTML file that
// opens without a server. data must come from encoding/json, which escapes "<".
func Static(data []byte) ([]byte, error) {
	if !bytes.Contains(Index, marker) {
		return nil, fmt.Errorf("index.html thiếu vị trí nhúng dữ liệu")
	}
	return bytes.Replace(Index, marker, append(append([]byte(`<script id="soat-data" type="application/json">`), data...), "</script>"...), 1), nil
}
