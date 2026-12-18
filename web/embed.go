// Package web embeds the static HTML, CSS, and JavaScript assets for the
// Nexus dashboard. It contains no server or consensus logic.
package web

import "embed"

// Files contains the embedded web UI assets (index.html, app.css, app.js).
//
//go:embed index.html app.css app.js
var Files embed.FS
