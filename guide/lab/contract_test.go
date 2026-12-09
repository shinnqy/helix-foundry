// Run from the learner's backend module with ACME_PDF pointing to the example contract.
package evidence_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/helixdb/helix-foundry/backend/document/read"
)

func TestContractEvidence(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("ACME_PDF"))
	if err != nil {
		t.Fatal(err)
	}
	reader := read.PDFs{
		PDFium: read.NewPDFium(read.PDFMemoryLimit),
		Limits: read.PDFLimits{MaxPages: 150, MaxTextBytes: 1 << 20},
	}
	text, pages, unreadable, err := reader.Text(context.Background(), data)
	if err != nil || unreadable != nil {
		t.Fatalf("contract read: %v, %v", err, unreadable)
	}
	for i, page := range strings.Split(text, "\f") {
		line := strings.Join(strings.Fields(page), " ")
		const clause = "written notice at least 30 days before the end of the term"
		if strings.Contains(line, clause) && strings.Contains(line, "Brightmoor") {
			t.Logf("Brightmoor contract, page %d of %d: %s", i+1, pages, clause)
			return
		}
	}
	t.Fatalf("missing notice clause in %d pages: %q", pages, text)
}
