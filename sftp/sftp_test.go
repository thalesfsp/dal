package sftp

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/thalesfsp/dal/v3/internal/shared"
	"github.com/thalesfsp/params/v2/count"
	"github.com/thalesfsp/params/v2/create"
	"github.com/thalesfsp/params/v2/customsort"
	deleteparams "github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/list"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
	"golang.org/x/crypto/ssh"
)

var listParam = &list.List{
	Limit:  10,
	Fields: []string{"id", "name", "version"},
	Offset: 0,
	Sort:   [][]string{{"id", customsort.Asc}},
	Search: "*",
}

//////
// Tests.
//////

//nolint:gosec
func TestNew(t *testing.T) {
	if !shared.IsEnvironment(shared.Integration) {
		t.Skip("Skipping test. Not in e2e " + shared.Integration + "environment.")
	}

	if os.Getenv("SFTP_SKIP") == "true" {
		t.Skip("Skipping test. SFTP_SKIP is set to true.")
	}

	t.Setenv("HTTPCLIENT_METRICS_PREFIX", "dal_"+Name+"_test")

	addr := os.Getenv("STFP_ADDR")
	user := os.Getenv("STFP_USER")
	pwd := os.Getenv("STFP_PASSWORD")
	trgtDir := os.Getenv("SFTP_DIR")
	filename := os.Getenv("SFTP_FILENAME")

	if addr == "" || user == "" || pwd == "" {
		t.Fatal("STFP_ADDR, STFP_USER or STFP_PASSWORD is not set")
	}

	type args struct {
		ctx context.Context
		id  string
	}
	tests := []struct {
		name    string
		args    args
		want    any
		wantErr bool
	}{
		{
			name: "Shoud work - E2E",
			args: args{
				ctx: t.Context(),
				id:  shared.DocumentID,
			},
			want:    nil,
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			//////
			// Tear up.
			//////

			ctx, cancel := context.WithTimeout(tt.args.ctx, shared.DefaultTimeout)
			defer cancel()

			str, err := New(ctx, addr, &Config{
				User: user,
				Auth: []ssh.AuthMethod{
					ssh.Password(pwd),
				},
				HostKeyCallback: ssh.InsecureIgnoreHostKey(),
				Timeout:         5 * time.Second,
			})

			assert.NoError(t, err)
			assert.NotNil(t, str)

			if str == nil {
				t.Fatal("str or str.Client is nil")
			}
			// Storage metrics are process-global, keyed by storage name, so every
			// test in this package accumulates into the same counters. The absolute
			// assertions at the end of this test need a known baseline.
			shared.ResetCounters(
				str.GetCounterCounted(), str.GetCounterCountedFailed(),
				str.GetCounterCreated(), str.GetCounterCreatedFailed(),
				str.GetCounterDeleted(), str.GetCounterDeletedFailed(),
				str.GetCounterListed(), str.GetCounterListedFailed(),
				str.GetCounterRetrieved(), str.GetCounterRetrievedFailed(),
				str.GetCounterUpdated(), str.GetCounterUpdatedFailed(),
			)

			trgt := fmt.Sprintf("%s/%s", trgtDir, filename)

			// Ensures that document will be deleted after the test even if it
			// fails.
			defer func() {
				assert.NoError(t, str.Delete(ctx, tt.args.id, trgt, &deleteparams.Delete{}))
			}()

			//////
			// Should be able to insert doc.
			//////

			insertedItem := shared.TestDataWithID

			id, err := str.Create(ctx, tt.args.id, trgt, insertedItem, &create.Create{})
			assert.NotEmpty(t, id)
			assert.NoError(t, err)
			assert.Nil(t, err)

			// Give enough time for the data to be inserted.
			time.Sleep(1 * time.Second)

			//////
			// Should be able to retrieve doc.
			//////

			var retrievedItem shared.TestDataWithIDS

			assert.NoError(t, str.Retrieve(ctx, tt.args.id, trgt, &retrievedItem, &retrieve.Retrieve{}))
			assert.Equal(t, insertedItem, &retrievedItem)

			//////
			// Should be able to update doc.
			//////

			updatedItem := shared.UpdatedTestDataID
			assert.NoError(t, str.Update(ctx, tt.args.id, trgt, updatedItem, &update.Update{}))

			// Give enough time for the data to be updated.
			time.Sleep(1 * time.Second)

			//////
			// Should confirm the doc is updated.
			//////

			var retrievedUpdatedItem shared.TestDataWithIDS

			assert.NoError(t, str.Retrieve(ctx, tt.args.id, trgt, &retrievedUpdatedItem, &retrieve.Retrieve{}))
			assert.Equal(t, &retrievedUpdatedItem, updatedItem)

			//////
			// Should be able to count doc.
			//////

			count, err := str.Count(ctx, trgtDir, &count.Count{
				Search: listParam.Search,
			})

			assert.NoError(t, err)
			assert.EqualValues(t, 1, count)

			//////
			// Should be able to list doc.
			//////

			var listItems ResponseList[shared.TestDataWithIDS]

			assert.NoError(t, str.List(tt.args.ctx, trgtDir, &listItems, listParam))
			assert.NotNil(t, listItems)
			assert.NotEmpty(t, listItems.Items)

			// Ensure that the test item is in the list.
			found := false

			for _, item := range listItems.Items {
				if item.ID == tt.args.id {
					found = true

					break
				}
			}

			assert.True(t, found)

			//////
			// Tear down.
			//////

			//////
			// Should be able to delete docs.
			//////

			assert.NoError(t, str.Delete(ctx, tt.args.id, trgt, &deleteparams.Delete{}))

			// Give enough time for the data to be deleted.
			time.Sleep(1 * time.Second)

			//////
			// Should confirm there's no docs.
			//////

			var emptyListItems ResponseList[shared.TestDataWithIDS]

			assert.NoError(t, str.List(tt.args.ctx, trgtDir, &emptyListItems, listParam))
			assert.NotNil(t, emptyListItems)
			assert.Empty(t, emptyListItems.Items)

			// Should check if the metrics are working.
			assert.Equal(t, int64(1), str.GetCounterCounted().Value())
			assert.Equal(t, int64(0), str.GetCounterCountedFailed().Value())
			assert.Equal(t, int64(1), str.GetCounterDeleted().Value())
			assert.Equal(t, int64(0), str.GetCounterDeletedFailed().Value())
			assert.Equal(t, int64(2), str.GetCounterRetrieved().Value())
			assert.Equal(t, int64(0), str.GetCounterRetrievedFailed().Value())
			assert.Equal(t, int64(2), str.GetCounterListed().Value())
			assert.Equal(t, int64(0), str.GetCounterListedFailed().Value())
			assert.Equal(t, int64(1), str.GetCounterCreated().Value())
			assert.Equal(t, int64(0), str.GetCounterCreatedFailed().Value())
			assert.Equal(t, int64(1), str.GetCounterUpdated().Value())
			assert.Equal(t, int64(0), str.GetCounterUpdatedFailed().Value())
		})
	}
}
