package redis

import (
	"testing"

	"github.com/thalesfsp/dal/v4/adapter/paramtest"
	"github.com/thalesfsp/dal/v4/storage"
)

func TestRedis_MergesCallerParamsWithDefaults(t *testing.T) {
	base, err := storage.New(t.Context(), Name)
	if err != nil {
		t.Fatal(err)
	}

	paramtest.AssertMergedDefaults(t, &Redis{Storage: base}, paramtest.Defaults{
		CountSearch: "*",
		ListSearch:  "*",
	})
}
