package scenario

import (
	"context"
	"net/url"
	"strconv"

	"memoryplanet/journey-prober/internal/publicapi"
)

type mapItem struct {
	Type   string  `json:"type"`
	ID     string  `json:"id"`
	Owner  string  `json:"owner_id"`
	Title  string  `json:"title"`
	Lon    float64 `json:"lon"`
	Lat    float64 `json:"lat"`
	Count  int     `json:"count"`
	Bounds Bounds  `json:"bounds"`
	Token  string  `json:"cluster_token"`
}

func (r *Reads) globe(ctx context.Context) error {
	b := r.baseline.Bounds
	query := url.Values{"owner": {"me"}, "author_id": {r.baseline.OwnerID}, "tag_id": {r.baseline.TagID}, "viewport_id": {r.baseline.Namespace}}
	for name, value := range map[string]float64{"west": b.West, "east": b.East, "south": b.South, "north": b.North, "zoom": r.baseline.Zoom} {
		query.Set(name, strconv.FormatFloat(value, 'f', -1, 64))
	}
	var page struct {
		Viewport  string    `json:"viewport_id"`
		Version   string    `json:"clustering_version"`
		Truncated *bool     `json:"truncated"`
		Items     []mapItem `json:"items"`
	}
	if _, err := r.client.JSON(ctx, "GET", "/api/v1/map/memories?"+query.Encode(), nil, &page, publicapi.Call{}); err != nil {
		return err
	}
	if page.Viewport != r.baseline.Namespace || page.Version != "grid-v1" || page.Truncated == nil || *page.Truncated || len(page.Items) == 0 || len(page.Items) > LibraryPageSize {
		return ErrResponse
	}
	total := 0
	seen := make(map[string]bool, len(page.Items))
	covered := make(map[string]bool, LibraryPageSize)
	for _, item := range page.Items {
		point := Point{Lon: item.Lon, Lat: item.Lat}
		if item.Count < 1 || item.Count > LibraryPageSize || !item.Bounds.valid() || !item.Bounds.contains(point) ||
			!b.contains(Point{Lon: item.Bounds.West, Lat: item.Bounds.South}) || !b.contains(Point{Lon: item.Bounds.East, Lat: item.Bounds.North}) {
			return ErrResponse
		}
		key := item.ID
		switch item.Type {
		case "pin":
			expected, exists := r.records[item.ID]
			if !exists || item.Owner != r.baseline.OwnerID || item.Title != expected.Title || item.Count != 1 || !samePoint(point, expected.Point) || item.Token != "" {
				return ErrResponse
			}
		case "cluster":
			key = item.Token
			if key == "" || item.Count < 2 || item.ID != "" || item.Owner != "" {
				return ErrResponse
			}
		default:
			return ErrResponse
		}
		if seen[key] {
			return ErrResponse
		}
		seen[key] = true
		// The known baseline lets us verify actual point coverage, even when
		// the service returns clusters instead of individual record IDs.
		var center Point
		members := 0
		expectedBounds := Bounds{West: 180, South: 90, East: -180, North: -90}
		for id, record := range r.records {
			if !item.Bounds.contains(record.Point) {
				continue
			}
			if covered[id] {
				return ErrResponse
			}
			covered[id] = true
			members++
			center.Lon += record.Point.Lon
			center.Lat += record.Point.Lat
			expectedBounds.West = min(expectedBounds.West, record.Point.Lon)
			expectedBounds.East = max(expectedBounds.East, record.Point.Lon)
			expectedBounds.South = min(expectedBounds.South, record.Point.Lat)
			expectedBounds.North = max(expectedBounds.North, record.Point.Lat)
		}
		if members != item.Count || !samePoint(Point{Lon: expectedBounds.West, Lat: expectedBounds.South}, Point{Lon: item.Bounds.West, Lat: item.Bounds.South}) ||
			!samePoint(Point{Lon: expectedBounds.East, Lat: expectedBounds.North}, Point{Lon: item.Bounds.East, Lat: item.Bounds.North}) {
			return ErrResponse
		}
		center.Lon /= float64(members)
		center.Lat /= float64(members)
		if !samePoint(point, center) {
			return ErrResponse
		}
		total += item.Count
	}
	if total != LibraryPageSize || len(covered) != LibraryPageSize {
		return ErrResponse
	}
	return nil
}
