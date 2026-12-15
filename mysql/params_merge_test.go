package mysql

import (
	"testing"

	"github.com/thalesfsp/dal/v4/adapter/paramtest"
	"github.com/thalesfsp/dal/v4/storage"
)

func TestMySQL_MergesCallerParamsWithDefaults(t *testing.T) {
	base, err := storage.New(t.Context(), Name)
	if err != nil {
		t.Fatal(err)
	}

	paramtest.AssertMergedDefaults(t, &MySQL{Storage: base}, paramtest.Defaults{
		CountSearch: "SELECT COUNT(*) FROM merge_target",
		ListSearch:  "SELECT * FROM merge_target",
	})
}
