// Package custom is where your team adds steps written in Go. Register a
// function here and call it from YAML with `call: name` and `with: {...}`.
// The returned document goes through the same expect/capture as any other step.
package custom

import (
	"context"
	"fmt"
	"sort"

	"soat/internal/assert"
	"soat/internal/driver"
	"soat/internal/engine"
	"soat/internal/vars"
)

// Funcs is the registry.
var Funcs = map[string]engine.Func{
	"reconcile": reconcile,
}

// reconcile compares two result sets that live in different databases, joined
// by a key column. SQL cannot do this in one query when each service owns its
// own database.
//
//	with:
//	  left:  {conn: orders,   query: "select id::text as key, amount from ..."}
//	  right: {conn: payments, query: "select order_id::text as key, amount from ..."}
//	  args: ["..."]
func reconcile(ctx context.Context, c *driver.Clients, args map[string]any) (driver.Doc, error) {
	params, _ := args["args"].([]any)
	load := func(side string) (map[string]map[string]any, error) {
		m, _ := args[side].(map[string]any)
		conn, query := vars.ToString(m["conn"]), vars.ToString(m["query"])
		db := c.PG[conn]
		if db == nil {
			return nil, fmt.Errorf("%s: postgres %q chưa khai báo", side, conn)
		}
		d, err := db.Query(ctx, query, params)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", side, err)
		}
		out := map[string]map[string]any{}
		for _, r := range d["rows"].([]any) {
			row := r.(map[string]any)
			k, ok := row["key"]
			if !ok {
				return nil, fmt.Errorf("%s: truy vấn phải trả về cột key", side)
			}
			out[vars.ToString(k)] = row
		}
		return out, nil
	}
	l, err := load("left")
	if err != nil {
		return nil, err
	}
	r, err := load("right")
	if err != nil {
		return nil, err
	}
	onlyLeft, onlyRight, diff := []any{}, []any{}, []any{}
	matched := 0
	for k, a := range l {
		b, ok := r[k]
		switch {
		case !ok:
			onlyLeft = append(onlyLeft, k)
		case !assert.Equal(map[string]any(a), map[string]any(b)):
			diff = append(diff, map[string]any{"key": k, "left": a, "right": b})
		default:
			matched++
		}
	}
	for k := range r {
		if _, ok := l[k]; !ok {
			onlyRight = append(onlyRight, k)
		}
	}
	for _, x := range [][]any{onlyLeft, onlyRight} {
		sort.Slice(x, func(i, j int) bool { return x[i].(string) < x[j].(string) })
	}
	return driver.Doc{"matched": matched, "only_left": onlyLeft, "only_right": onlyRight, "different": diff}, nil
}
