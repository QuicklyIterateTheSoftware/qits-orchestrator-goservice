package bus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
)

// Every Event* name constant of bus.go has a retention, except the one only consumed.
func TestEveryPublishedEventHasAKeep(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "bus.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	published := 0
	ast.Inspect(file, func(n ast.Node) bool {
		v, ok := n.(*ast.ValueSpec)
		if !ok || !strings.HasPrefix(v.Names[0].Name, "Event") {
			return true
		}
		name, err := strconv.Unquote(v.Values[0].(*ast.BasicLit).Value)
		if err != nil {
			t.Fatal(err)
		}
		if name == EventDeploymentActive {
			return true
		}
		published++
		if !keeps[name].Declared() {
			t.Errorf("%s declares no retention", name)
		}
		return true
	})
	if published != len(keeps) {
		t.Errorf("%d names, %d retentions", published, len(keeps))
	}
}
