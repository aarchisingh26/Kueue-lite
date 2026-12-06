package engine

import (
	"os/exec"
	"strings"
	"testing"
)

func TestStandardLibraryOnly(t *testing.T) {
	for _, pkg := range []string{"kueuelite/engine", "kueuelite/sim"} {
		t.Run(pkg, func(t *testing.T) {
			out, err := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", pkg).Output()
			if err != nil {
				t.Fatalf("go list %s: %v", pkg, err)
			}
			for _, dep := range strings.Fields(string(out)) {
				if dep != pkg && !strings.HasPrefix(dep, "kueuelite/engine") && !strings.HasPrefix(dep, "kueuelite/sim") {
					t.Errorf("got non-standard dependency %q, want standard library only", dep)
				}
			}
		})
	}
}
