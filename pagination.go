package therundown

import "iter"

// paginate walks a cursor-paged endpoint and yields every item.
//
// It stops when a page has no next cursor, has no items, or repeats a cursor it already used.
// An error ends the loop: it is yielded once, as the second value, with a zero item.
func paginate[Page any, Item any](
	start string,
	fetch func(cursor string) (Page, error),
	items func(Page) []Item,
	next func(Page) string,
) iter.Seq2[Item, error] {
	return func(yield func(Item, error) bool) {
		seen := map[string]bool{}
		if start != "" {
			seen[start] = true
		}
		cursor := start
		for {
			page, err := fetch(cursor)
			if err != nil {
				var zero Item
				yield(zero, err)
				return
			}
			batch := items(page)
			for _, item := range batch {
				if !yield(item, nil) {
					return
				}
			}
			cursor = next(page)
			if cursor == "" || len(batch) == 0 || seen[cursor] {
				return
			}
			seen[cursor] = true
		}
	}
}

// lastItem returns the last item of a page, or nil for an empty page. It serves endpoints that
// page by the last item of the previous page.
func lastItem[T any](items []*T) *T {
	if len(items) == 0 {
		return nil
	}
	return items[len(items)-1]
}
