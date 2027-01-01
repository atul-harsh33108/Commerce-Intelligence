package migrate

import (
	"testing"
	"testing/fstest"
)

func TestLoadMigrationsNumericOrder(t *testing.T) {
	fsys := fstest.MapFS{
		"V10__ten.sql":  {Data: []byte("SELECT 10;")},
		"V2__two.sql":   {Data: []byte("SELECT 2;")},
		"V1__one.sql":   {Data: []byte("SELECT 1;")},
		"V3__three.sql": {Data: []byte("SELECT 3;")},
	}
	migs, err := loadMigrations(fsys)
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	want := []string{"1", "2", "3", "10"}
	if len(migs) != len(want) {
		t.Fatalf("got %d migrations, want %d", len(migs), len(want))
	}
	for i, w := range want {
		if migs[i].Version != w {
			t.Fatalf("migs[%d].Version = %s, want %s", i, migs[i].Version, w)
		}
	}
}
