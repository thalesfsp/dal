package storage

import (
	"context"

	"github.com/thalesfsp/concurrentloop"
	"github.com/thalesfsp/params/v2/count"
	"github.com/thalesfsp/params/v2/create"
	deleteparams "github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/list"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

//////
// Vars, consts, and types.
//////

// Map is a map of strgs
type Map map[string]IStorage

//////
// Helpers.
//////

// indexSlice builds [0, 1, ..., n-1] so concurrentloop.Map never formats
// concrete adapter structs or raw IDs via %+v into error messages.
func indexSlice(n int) []int {
	indices := make([]int, n)
	for i := range indices {
		indices[i] = i
	}

	return indices
}

//////
// Methods.
//////

// String implements the Stringer interface.
func (m Map) String() string {
	// Iterate over the map and print the storage name.
	// Output: "1, 2, 3"
	var s string

	for k := range m {
		s += k + ", "
	}

	// Remove the last comma.
	if len(s) > 0 {
		s = s[:len(s)-2]
	}

	return s
}

// ToSlice converts Map to Slice of IStorage.
//
//nolint:prealloc
func (m Map) ToSlice() []IStorage {
	var s []IStorage

	for _, strg := range m {
		s = append(s, strg)
	}

	return s
}

//////
// 1:N Operations.
//////

// CountFromMany counts documents concurrently against all DALs in the map.
func CountFromMany(
	ctx context.Context,
	m Map,
	target string,
	prm *count.Count,
	options ...Func[*count.Count],
) ([]int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) (int64, error) {
		return Count(ctx, storages[idx], target, prm, options...)
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// CreateIntoMany creates one document concurrently against all DALs in the map.
func CreateIntoMany[T any](
	ctx context.Context,
	m Map,
	id, target string,
	t T,
	prm *create.Create,
	options ...Func[*create.Create],
) ([]string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) (string, error) {
		return Create(ctx, storages[idx], id, target, t, prm, options...)
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// DeleteFromMany deletes one documents concurrently against all DALs in the map.
func DeleteFromMany(
	ctx context.Context,
	m Map,
	id, target string,
	prm *deleteparams.Delete,
	options ...Func[*deleteparams.Delete],
) ([]bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) (bool, error) {
		if err := Delete(ctx, storages[idx], id, target, prm, options...); err != nil {
			return false, err
		}

		return true, nil
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// ListFromMany lists documents concurrently against all DALs in the map.
//
// NOTE: The results are flattened into a single slice.
func ListFromMany[T any](
	ctx context.Context,
	m Map,
	target string,
	prm *list.List,
	options ...Func[*list.List],
) ([]T, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) ([]T, error) {
		return List[[]T](ctx, storages[idx], target, prm, options...)
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return Flatten2D(r), nil
}

// RetrieveFromMany retrieves one document concurrently against all DALs in the
// map.
func RetrieveFromMany[T any](
	ctx context.Context,
	m Map,
	id, target string,
	prm *retrieve.Retrieve,
	options ...Func[*retrieve.Retrieve],
) ([]T, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) (T, error) {
		return Retrieve[T](ctx, storages[idx], id, target, prm, options...)
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// UpdateIntoMany updates one document concurrently against all DALs in the map.
func UpdateIntoMany(
	ctx context.Context,
	m Map,
	id, target string,
	v any,
	prm *update.Update,
	options ...Func[*update.Update],
) ([]bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	storages := m.ToSlice()

	r, errs := concurrentloop.Map(ctx, indexSlice(len(storages)), func(ctx context.Context, idx int) (bool, error) {
		if err := Update(ctx, storages[idx], id, target, v, prm, options...); err != nil {
			return false, err
		}

		return true, nil
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

//////
// N:1 Operations.
//////

// CreateMany creates many documents concurrently against the same DAL.
func CreateMany[T any](
	ctx context.Context,
	str IStorage,
	target string,
	prm *create.Create,
	itemsMap map[string]T,
) ([]string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	r, errs := concurrentloop.MapM(ctx, itemsMap, func(ctx context.Context, key string, item T) (string, error) {
		id, err := Create(ctx, str, key, target, item, prm)
		if err != nil {
			return "", err
		}

		return id, nil
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// DeleteMany deletes many documents concurrently against the same DAL.
func DeleteMany(
	ctx context.Context,
	str IStorage,
	target string,
	prm *deleteparams.Delete,
	ids ...string,
) ([]bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	r, errs := concurrentloop.Map(ctx, indexSlice(len(ids)), func(ctx context.Context, idx int) (bool, error) {
		if err := Delete(ctx, str, ids[idx], target, prm); err != nil {
			return false, err
		}

		return true, nil
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// RetrieveMany retrieves many documents concurrently against the same DAL.
func RetrieveMany[T any](
	ctx context.Context,
	str IStorage,
	target string,
	prm *retrieve.Retrieve,
	ids ...string,
) ([]T, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	r, errs := concurrentloop.Map(ctx, indexSlice(len(ids)), func(ctx context.Context, idx int) (T, error) {
		return Retrieve[T](ctx, str, ids[idx], target, prm)
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}

// UpdateMany updates many documents concurrently against the same DAL.
func UpdateMany[T any](
	ctx context.Context,
	str IStorage,
	target string,
	prm *update.Update,
	itemsMap map[string]T,
) ([]bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	r, errs := concurrentloop.MapM(ctx, itemsMap, func(ctx context.Context, key string, item T) (bool, error) {
		if err := Update(ctx, str, key, target, item, prm); err != nil {
			return false, err
		}

		return true, nil
	}, concurrentloop.WithRemoveZeroValues(false), concurrentloop.WithRedactItemInError(true), concurrentloop.WithWaitOnCancel(true))

	if len(errs) > 0 {
		return nil, errs
	}

	return r, nil
}
