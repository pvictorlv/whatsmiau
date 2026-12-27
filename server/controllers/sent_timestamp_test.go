package controllers

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestSentTimestampIsInSeconds(t *testing.T) {
	const second = 1_798_372_800

	for _, at := range []time.Time{
		time.Unix(second, 0),
		time.Unix(second, 0).UTC(),
		time.Unix(second, 987_654_321),
	} {
		if got := sentTimestamp(at); got != second {
			t.Errorf("sentTimestamp(%v) = %d, want %d", at, got, second)
		}
	}

	if got := sentTimestamp(time.Time{}); got != 0 {
		t.Errorf("an ack without a time must give 0, got %d", got)
	}
}

// Every send response goes through sentTimestamp. The conversion used to be
// repeated in each handler, and all but the edit one had the wrong unit.
func TestSendResponsesShareTheTimestamp(t *testing.T) {
	field := regexp.MustCompile(`MessageTimestamp:\s*(.+),`)
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}

	responses := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range field.FindAllStringSubmatch(string(source), -1) {
			responses++
			if match[1] != "sentTimestamp(res.CreatedAt)" {
				t.Errorf("%s: MessageTimestamp is %s, want sentTimestamp(res.CreatedAt)", file, match[1])
			}
		}
	}
	if responses == 0 {
		t.Fatal("no send response found")
	}
}
