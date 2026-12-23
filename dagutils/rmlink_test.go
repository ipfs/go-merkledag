package dagutils

import (
	"context"
	"testing"

	dag "github.com/ipfs/go-merkledag"
)

func TestRmLinkNestedMissingWithNilSourceNoPanic(t *testing.T) {
	ctx := context.Background()
	root := new(dag.ProtoNode)
	child := new(dag.ProtoNode)
	if err := root.AddNodeLink("a", child); err != nil {
		t.Fatal(err)
	}
	// NewDagEditor documents that nil source is valid.
	ed := NewDagEditor(root, nil)
	if err := ed.RmLink(ctx, "a/missing"); err == nil {
		t.Fatalf("expected error removing missing nested link, got nil")
	}
}
