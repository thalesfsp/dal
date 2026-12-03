package sqlite

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/thalesfsp/dal/v3/internal/shared"
	"github.com/thalesfsp/params/v2/create"
	deleteparams "github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

func TestNew(t *testing.T) {
	if !shared.IsEnvironment(shared.Integration) {
		t.Skip("Skipping test. Not in e2e " + shared.Integration + "environment.")
	}

	if os.Getenv("SQLITE_SKIP") == "true" {
		t.Skip("Skipping test. SFTP_SKIP is set to true.")
	}

	t.Setenv("HTTPCLIENT_METRICS_PREFIX", "dal_"+Name+"_test")

	host := os.Getenv("SQLITE_DB")

	if host == "" {
		t.Fatal("SQLITE_DB is not set")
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

			str, err := New(ctx, host)
			assert.NoError(t, err)
			assert.NotNil(t, str)

			if str == nil || str.Client == nil {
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

			// Ensures that document will be deleted after the test even if it
			// fails.
			defer func() {
				// Get client (cast to *sqlx.DB) and delete "test" table
				// content.
				if str == nil || str.GetClient() == nil {
					t.Fatal(Name, "client is nil")
				}

				defer str.Client.Close()

				assert.NoError(t, str.deleteTable(ctx, shared.TableName))
			}()

			// Create db.
			_ = str.createDB(ctx, shared.DatabaseName)

			// Create table.
			assert.NoError(t, str.createTable(ctx, shared.DatabaseName, `
			id varchar(255) PRIMARY KEY,
            name varchar(255) NOT NULL,
            version varchar(255) NOT NULL
			`))

			//////
			// Should be able to insert doc.
			//////

			insertedItem := shared.TestDataWithID

			id, err := str.Create(ctx, tt.args.id, shared.DatabaseName, insertedItem, &create.Create{})
			assert.NotEmpty(t, id)
			assert.NoError(t, err)

			// Give enough time for the data to be inserted.
			time.Sleep(1 * time.Second)

			//////
			// Should be able to retrieve doc.
			//////

			var retrievedItem shared.TestDataWithIDS

			assert.NoError(t, str.Retrieve(ctx, tt.args.id, shared.DatabaseName, &retrievedItem, &retrieve.Retrieve{}))
			assert.Equal(t, insertedItem, &retrievedItem)

			//////
			// Should be able to update doc.
			//////

			updatedItem := shared.UpdatedTestDataID
			assert.NoError(t, str.Update(ctx, tt.args.id, shared.DatabaseName, updatedItem, &update.Update{}))

			// Give enough time for the data to be updated.
			time.Sleep(1 * time.Second)

			//////
			// Should confirm the doc is updated.
			//////

			var retrievedUpdatedItem shared.TestDataWithIDS

			assert.NoError(t, str.Retrieve(ctx, tt.args.id, shared.DatabaseName, &retrievedUpdatedItem, &retrieve.Retrieve{}))
			assert.Equal(t, &retrievedUpdatedItem, updatedItem)

			//////
			// Should be able to count doc.
			//////

			count, err := str.Count(ctx, shared.DatabaseName, nil)

			assert.NoError(t, err)
			assert.EqualValues(t, 1, count)

			//////
			// Should be able to list doc.
			//////

			var listItems []shared.TestDataWithIDS

			assert.NoError(t, str.List(ctx, shared.DatabaseName, &listItems, nil))
			assert.NotNil(t, listItems)
			assert.NotEmpty(t, listItems)

			// Ensure that the test item is in the list.
			found := false

			for _, item := range listItems {
				if item.ID == tt.args.id {
					assert.Equal(t, retrievedUpdatedItem, item)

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

			assert.NoError(t, str.Delete(ctx, tt.args.id, shared.DatabaseName, &deleteparams.Delete{}))

			// Give enough time for the data to be deleted.
			time.Sleep(1 * time.Second)

			//////
			// Should confirm there's no docs.
			//////

			var emptyListItems []shared.TestDataWithIDS

			assert.NoError(t, str.List(ctx, shared.DatabaseName, &emptyListItems, nil))
			assert.Nil(t, emptyListItems)
			assert.Empty(t, emptyListItems)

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
