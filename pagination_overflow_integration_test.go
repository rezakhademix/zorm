package zorm

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestPagination_RejectsOverflowingOffset(t *testing.T) {
	db := setupSaveDB(t)
	defer db.Close()
	m := New[saveItem]().SetDB(db).OrderBy("id", "ASC")
	for _, paginate := range []func(context.Context, int, int) (*PaginationResult[saveItem], error){
		m.Paginate, m.SimplePaginate,
	} {
		result, err := paginate(context.Background(), math.MaxInt/2+2, 2)
		if !errors.Is(err, ErrInvalidModel) || result != nil {
			t.Errorf("overflowing page returned %+v, error = %v", result, err)
		}
	}
}
