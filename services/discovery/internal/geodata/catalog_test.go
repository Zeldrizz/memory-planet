package geodata

import (
	"strings"
	"testing"
)

func TestCityNamesNormalizeWithoutChangingCoordinates(t *testing.T) {
	line := "1835848\tSeoul\tSeoul\tСеул,서울,SEOUL,ＳＥＯＵＬ\t37.566\t126.978\tP\tPPLC\tKR\t\t11\t\t\t\t9600000\t\t0\tAsia/Seoul\t2026-09-01"
	city, err := Parse(line)
	if err != nil {
		t.Fatal(err)
	}
	if city.Names[Normalize(" СЕУЛ ")] != "Сеул" || city.Names["서울"] != "서울" || len(city.Names) != 3 ||
		city.Longitude != 126.978 {
		t.Fatal(city)
	}
	for _, bad := range []string{
		strings.Replace(line, "37.566", "NaN", 1),
		strings.Replace(line, "126.978", "181", 1),
		strings.Replace(line, "\tKR\t", "\t\t", 1),
		line + "\textra",
	} {
		if _, err = Parse(bad); err == nil {
			t.Fatal("malformed row accepted")
		}
	}
}
