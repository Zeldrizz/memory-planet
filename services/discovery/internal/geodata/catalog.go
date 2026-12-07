// Package geodata parses the public GeoNames cities500 exchange format. It never
// mixes source place names with private user memories or access-control data.
package geodata

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const SourceURL = "https://download.geonames.org/export/dump/cities500.zip"

type City struct {
	ID                   int64
	Name, ASCII, Country string
	Longitude, Latitude  float64
	Population           int64
	Modified             time.Time
	Names                map[string]string
}

type Place struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	Country   string  `json:"country"`
	Longitude float64 `json:"lon"`
	Latitude  float64 `json:"lat"`
	Source    string  `json:"source"`
}

func Normalize(value string) string {
	return strings.ToLower(norm.NFKC.String(strings.Join(strings.Fields(value), " ")))
}

func Parse(line string) (City, error) {
	var out City
	fields := strings.Split(line, "\t")
	if len(fields) != 19 || !utf8.ValidString(line) {
		return out, fmt.Errorf("invalid city row")
	}
	var err error
	out.ID, err = strconv.ParseInt(fields[0], 10, 64)
	if err != nil || out.ID < 1 {
		return out, fmt.Errorf("invalid city ID")
	}
	out.Name, out.ASCII, out.Country = fields[1], fields[2], fields[8]
	if len(out.Country) != 2 || out.Country[0] < 'A' || out.Country[0] > 'Z' || out.Country[1] < 'A' ||
		out.Country[1] > 'Z' ||
		out.Name == "" ||
		len(out.Name) > 1000 ||
		len(fields[3]) > 50000 {
		return out, fmt.Errorf("invalid city names")
	}
	out.Latitude, err = strconv.ParseFloat(fields[4], 64)
	if err != nil || math.IsNaN(out.Latitude) || math.Abs(out.Latitude) > 90 {
		return out, fmt.Errorf("invalid latitude")
	}
	out.Longitude, err = strconv.ParseFloat(fields[5], 64)
	if err != nil || math.IsNaN(out.Longitude) || math.Abs(out.Longitude) > 180 {
		return out, fmt.Errorf("invalid longitude")
	}
	if fields[6] != "P" {
		return out, fmt.Errorf("not a populated place")
	}
	out.Population, err = strconv.ParseInt(fields[14], 10, 64)
	if err != nil || out.Population < 0 {
		return out, fmt.Errorf("invalid population")
	}
	out.Modified, err = time.Parse("2006-01-02", fields[18])
	if err != nil {
		return out, fmt.Errorf("invalid modification date")
	}
	out.Names = map[string]string{}
	for _, name := range append([]string{out.Name, out.ASCII}, strings.Split(fields[3], ",")...) {
		name = strings.TrimSpace(name)
		normalized := Normalize(name)
		if normalized != "" && utf8.RuneCountInString(normalized) <= 200 &&
			!strings.ContainsAny(name, "\x00\r\n") {
			if _, ok := out.Names[normalized]; !ok {
				out.Names[normalized] = name
			}
		}
	}
	return out, nil
}
