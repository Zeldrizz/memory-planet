package postgres

import (
	"archive/zip"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"memoryplanet/discovery/internal/geodata"
	"memoryplanet/platform/fault"
)

// ImportCities is an operator operation, using migration-owner credentials. A
// bounded transaction makes the old complete catalog visible until commit.
func (s *Store) ImportCities(
	ctx context.Context,
	path, expectedSHA string,
	minimumRows int64,
) (int64, error) {
	input, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer input.Close()
	stat, err := input.Stat()
	if err != nil {
		return 0, err
	}
	if stat.Size() > 32<<20 {
		return 0, fmt.Errorf("city archive too large")
	}
	digest := sha256.New()
	if _, err = io.Copy(digest, input); err != nil {
		return 0, err
	}
	if len(expectedSHA) != 64 || hex.EncodeToString(digest.Sum(nil)) != expectedSHA {
		return 0, fmt.Errorf("city archive checksum mismatch")
	}
	archive, err := zip.NewReader(input, stat.Size())
	if err != nil {
		return 0, err
	}
	if len(archive.File) != 1 || archive.File[0].Name != "cities500.txt" ||
		archive.File[0].UncompressedSize64 > 128<<20 {
		return 0, fmt.Errorf("invalid city archive layout")
	}
	reader, err := archive.File[0].Open()
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	var count int64
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if _, e := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(716270011);

		SET LOCAL statement_timeout = '60s';
		`); e != nil {
			return e
		}
		// The advisory lock serializes catalogue versions. An unchanged, fully
		// imported version is retained even when a preparation Job is repeated.
		e := tx.QueryRow(ctx, `
            SELECT city_count
            FROM geodata.catalog_version
            WHERE singleton
                AND sha256 = $1
                AND city_count >= $2
        `, expectedSHA, minimumRows).Scan(&count)
		if e == nil {
			return nil
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if _, e = tx.Exec(ctx, `
            DELETE FROM geodata.city_names;
            DELETE FROM geodata.cities;
        `); e != nil {
			return e
		}
		count = 0
		scan := bufio.NewScanner(io.LimitReader(reader, 128<<20+1))
		scan.Buffer(make([]byte, 65536), 128<<10)
		cities := make([][]any, 0, 1000)
		names := make([][]any, 0, 10000)
		flush := func() error {
			if len(cities) == 0 {
				return nil
			}
			if _, e := tx.CopyFrom(
				ctx,
				pgx.Identifier{"geodata", "cities"},
				[]string{
					"id",
					"name",
					"ascii_name",
					"country",
					"longitude",
					"latitude",
					"population",
					"modified_on",
				},
				pgx.CopyFromRows(cities),
			); e != nil {
				return e
			}
			if _, e := tx.CopyFrom(
				ctx,
				pgx.Identifier{"geodata", "city_names"},
				[]string{"city_id", "normalized", "display_name"},
				pgx.CopyFromRows(names),
			); e != nil {
				return e
			}
			cities = cities[:0]
			names = names[:0]
			return nil
		}
		for scan.Scan() {
			city, e := geodata.Parse(scan.Text())
			if e != nil {
				return fmt.Errorf("city row %d: %w", count+1, e)
			}
			count++
			if count > 500000 {
				return fmt.Errorf("city count exceeded")
			}
			cities = append(
				cities,
				[]any{
					city.ID,
					city.Name,
					city.ASCII,
					city.Country,
					city.Longitude,
					city.Latitude,
					city.Population,
					city.Modified,
				},
			)
			for normalized, display := range city.Names {
				names = append(names, []any{city.ID, normalized, display})
			}
			if len(cities) >= 1000 {
				if e = flush(); e != nil {
					return e
				}
			}
		}
		if e := scan.Err(); e != nil {
			return e
		}
		if count < minimumRows {
			return fmt.Errorf("incomplete city catalog")
		}
		if e := flush(); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `
		INSERT INTO
		    geodata.catalog_version (singleton, source_url, sha256, city_count)
		VALUES
		    (true, $1, $2, $3)
		ON CONFLICT (singleton) DO UPDATE
		SET
		    source_url = excluded.source_url,
		    sha256 = excluded.sha256,
		    city_count = excluded.city_count,
		    imported_at = now()
		`, geodata.SourceURL, expectedSHA, count)
		return e
	})
	return count, err
}

func normalizedCityQuery(query string) (string, error) {
	normalized := geodata.Normalize(query)
	if !utf8.ValidString(query) || utf8.RuneCountInString(normalized) < 2 || utf8.RuneCountInString(normalized) > 200 {
		return "", fault.Invalid("q", "Use 2–200 characters.")
	}
	return normalized, nil
}

func (s *Store) SearchCities(ctx context.Context, query string) ([]geodata.Place, error) {
	normalized, err := normalizedCityQuery(query)
	if err != nil {
		return nil, err
	}
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(normalized)
	rows, err := s.Pool.Query(ctx, `
	WITH
	    candidates AS MATERIALIZED (
	        SELECT city_id,
	            display_name,
	            (normalized = $1) exact
	        FROM geodata.city_names
	        WHERE normalized LIKE $2
	        ORDER BY normalized,
	            city_id
	        LIMIT 5000
	    ),
	    ranked AS (
	        SELECT c.id,
	            c.name,
	            c.country,
	            c.longitude,
	            c.latitude,
	            c.population,
	            bool_or(n.exact) exact,
	            min(n.display_name) FILTER (
	                WHERE n.exact
	            ) matched
	        FROM candidates n
	            JOIN geodata.cities c ON c.id = n.city_id
	        GROUP BY c.id
	    )
	SELECT id,
	    coalesce(matched, name),
	    country,
	    longitude,
	    latitude
	FROM ranked
	ORDER BY exact DESC,
	    population DESC,
	    id
	LIMIT 7
	`, normalized, escaped+"%")
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	out := []geodata.Place{}
	for rows.Next() {
		var p geodata.Place
		var id int64
		if err = rows.Scan(&id, &p.Name, &p.Country, &p.Longitude, &p.Latitude); err != nil {
			return nil, err
		}
		p.ID = "geonames:" + strconv.FormatInt(id, 10)
		p.Source = "GEONAMES"
		out = append(out, p)
	}
	return out, rows.Err()
}
