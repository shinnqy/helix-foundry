// Read the published object reached through this connector's table metadata.
package evidence_test

import (
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	_ "github.com/go-sql-driver/mysql"
	"github.com/helixdb/helix-foundry/backend/local"
	"github.com/helixdb/helix-foundry/backend/snapshot"
)

func TestSubscriptionSnapshot(t *testing.T) {
	lab := os.Getenv("LAB")
	id, err := os.ReadFile(filepath.Join(lab, "connector-id"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("mysql", os.Getenv("HELIX_DB_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var key string
	if err := db.QueryRowContext(t.Context(), "SELECT s3_key FROM connector_tables WHERE connector_id=? AND table_name='subscriptions'", strings.TrimSpace(string(id))).Scan(&key); err != nil {
		t.Fatal(err)
	}
	cfg := local.AWSConfig("us-east-1", local.S3{
		Endpoint: os.Getenv("HELIX_LOCAL__S3__ENDPOINT"), AccessKeyID: "foundry",
		SecretAccessKey: os.Getenv("HELIX_LOCAL__S3__SECRET_ACCESS_KEY"),
	})
	objects := snapshot.NewS3(s3.NewFromConfig(cfg), "foundry-data")
	body, err := objects.Open(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	rows, err := gzip.NewReader(body)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	decoder := json.NewDecoder(rows)
	for {
		var row struct {
			Subscription string      `json:"subscription_id"`
			Account      string      `json:"account_id"`
			Seats        json.Number `json:"seats"`
		}
		if err := decoder.Decode(&row); err != nil {
			if errors.Is(err, io.EOF) {
				t.Fatal("SUB-2028 missing from published snapshot")
			}
			t.Fatal(err)
		}
		if row.Subscription != "SUB-2028" {
			continue
		}
		want := os.Getenv("EXPECTED_SEATS")
		if want == "" {
			want = "120"
		}
		if row.Account != "ACC-1023" || row.Seats.String() != want {
			t.Fatalf("snapshot row = %+v, expected ACC-1023 and %s seats", row, want)
		}
		t.Logf("%s: %s belongs to %s, seats=%s", key, row.Subscription, row.Account, row.Seats)
		return
	}
}
