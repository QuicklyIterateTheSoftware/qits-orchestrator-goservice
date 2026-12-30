// Package nodescontrol is a committed copy of the golden masters of
// nodes-control-goservice, of the project nodes, that this service's pact is
// written from (qits-5791, qits-5958). No repository of the project qits may name a module
// of another project in go.mod (qits-5163). README.md says how to refresh it.
package nodescontrol

import "embed"

// FS holds the golden-masters directory.
//
//go:embed all:golden-masters
var FS embed.FS
