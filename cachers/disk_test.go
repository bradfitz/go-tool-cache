package cachers

import (
	"os"
	"strings"
	"testing"
)

func TestDiskCacheMissingOutput(t *testing.T) {
	dc := &DiskCache{Dir: t.TempDir()}
	const actionID, outputID = "aaaa", "bbbb"
	body := strings.NewReader("cached output")
	path, err := dc.Put(t.Context(), actionID, outputID, int64(body.Len()), body)
	if err != nil {
		t.Fatal(err)
	}
	if id, got, err := dc.Get(t.Context(), actionID); err != nil || id != outputID || got != path {
		t.Fatalf("Get before removal = (%q, %q, %v), want (%q, %q, nil)", id, got, err, outputID, path)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if id, got, err := dc.Get(t.Context(), actionID); err != nil || id != "" || got != "" {
		t.Fatalf("Get after removal = (%q, %q, %v), want a cache miss", id, got, err)
	}
}
