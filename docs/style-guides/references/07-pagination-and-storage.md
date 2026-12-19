# 7. Pagination and storage

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A listing is a contract with a caller who loops until it is told there is no more. The loop must end, and one page must cost one page of work.

## 7.1 A next cursor is returned only when another item exists

A paged query MUST fetch one more row than the page size and MUST return a next cursor only when that extra row exists. It MUST NOT derive "there is more" from a full page.

Why: a last page that is exactly full is indistinguishable from a middle page, so a caller that follows the cursor requests an empty extra page, and a caller that treats an empty page as an error fails on valid data.

Bad:

```go
func listPage(rows []row, limit int) (page []row, next string) {
	if len(rows) == limit {
		next = encodeCursor(rows[len(rows)-1])
	}
	return rows, next
}
```

Good:

```go
func listPage(rows []row, limit int) (page []row, next string) {
	if len(rows) > limit {
		rows = rows[:limit]
		next = encodeCursor(rows[len(rows)-1])
	}
	return rows, next
}
```

Enforced by: review; a test with a row count that is an exact multiple of the page size.

## 7.2 A page size is clamped on the server

A paged endpoint MUST apply a default when the page size is absent or zero and MUST clamp it to a maximum. A requested size MUST NOT be used as given.

Why: a caller that asks for the maximum integer makes the server build one response from the whole store. The claim "a limit exists" is only as good as the line that clamps it.

Bad:

```go
func pageSize(requested uint64) uint64 {
	return requested
}
```

Good:

```go
func pageSize(requested uint64) uint64 {
	if requested == 0 {
		return defaultPageSize
	}
	return min(requested, maxPageSize)
}
```

Enforced by: review.

## 7.3 A page is cut in the store, not after loading everything

A paged or filtered endpoint MUST cut the page in the store query. It MUST NOT load every match into memory, sort it and then slice.

Why: the cost of a request then grows with the stored data and not with the page, which turns a cheap listing into a way to exhaust the node, and it does so on a path anyone can call.

Bad:

```go
func (s *store) list(offset, limit int) []record {
	all := s.loadAll()
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	return all[offset:min(offset+limit, len(all))]
}
```

Good:

```go
func (s *store) list(afterID uint64, limit int) ([]record, error) {
	return s.db.QueryRecords("id > ? ORDER BY id LIMIT ?", afterID, limit)
}
```

Enforced by: the review skills; review.
