package ui

import (
	"strings"
	"testing"
)

func TestPageFor(t *testing.T) {
	// The page and its source markers PageFor rewrites must still match.
	if strings.Count(builtPage(), aboutLink) != 1 {
		t.Fatalf("the About link is not in the page exactly once: PageFor would keep it")
	}
	if strings.Count(builtPage(), "<head>") != 1 {
		t.Fatalf("expected one <head> to put the <base> tag after")
	}
	if !strings.Contains(builtPage(), `meta[name="xray-stream"][content="off"]`) {
		t.Fatalf("the page does not read the xray-stream marker")
	}

	p := PageFor("/v1/maps/", false)
	if !strings.Contains(p, `<head><base href="/v1/maps/"><meta name="xray-stream" content="off">`) {
		t.Errorf("head: %.200s", p)
	}
	if strings.Contains(p, aboutLink) {
		t.Errorf("About link kept")
	}
	if strings.Contains(PageFor("/v1/maps/", true), `<meta name="xray-stream"`) {
		t.Errorf("stream marker set although the host serves /ws")
	}
	if got := PageFor(`/a"><script>x</script>/`, true); strings.Contains(got, `<base href="/a">`) || strings.Contains(got, `"><script>x`) {
		t.Errorf("base is not escaped: %.200s", got)
	}
}
