package report

import (
	_ "embed"
	"fmt"
	"html"
	"html/template"
	"io"
	"sort"
	"strings"
	"time"
)

//go:embed template.html
var pageTemplate string

var page = template.Must(template.New("report").Parse(pageTemplate))

type pageData struct {
	Data
	Chart template.HTML
}

// Render writes the report as one self-contained HTML file: inline CSS and
// SVG, no external resource, every table in a horizontal-scroll container.
func Render(w io.Writer, d Data) error {
	return page.Execute(w, pageData{Data: d, Chart: template.HTML(volumeSVG(d.Volume))})
}

// palette is colour-blind-safe enough for a handful of providers; extra
// providers cycle.
var palette = []string{"#2a6fdb", "#e08a00", "#1f9d6b", "#b84fb3", "#c9453d", "#6b7280"}

// volumeSVG draws calls per UTC day as bars stacked by provider. All
// user-supplied text goes through html.EscapeString.
func volumeSVG(points []Point) string {
	if len(points) == 0 {
		return ""
	}
	var days []time.Time
	perDay := map[time.Time]map[string]int64{}
	provSet := map[string]bool{}
	for _, p := range points {
		if perDay[p.Day] == nil {
			perDay[p.Day] = map[string]int64{}
			days = append(days, p.Day)
		}
		perDay[p.Day][p.Provider] += p.Calls
		provSet[p.Provider] = true
	}
	sort.Slice(days, func(i, j int) bool { return days[i].Before(days[j]) })
	var provs []string
	for p := range provSet {
		provs = append(provs, p)
	}
	sort.Strings(provs)
	var max int64 = 1
	for _, day := range days {
		var sum int64
		for _, c := range perDay[day] {
			sum += c
		}
		if sum > max {
			max = sum
		}
	}

	const (
		barW, gap, chartH, padTop, padBottom = 28, 8, 140, 16, 22
	)
	width := len(days)*(barW+gap) + gap
	if width < 120 {
		width = 120
	}
	height := padTop + chartH + padBottom
	var b strings.Builder
	fmt.Fprintf(&b, `<svg viewBox="0 0 %d %d" style="min-width:%dpx" role="img" aria-label="Calls per day by provider" preserveAspectRatio="xMinYMid meet">`, width, height, width)
	for i, day := range days {
		x := gap + i*(barW+gap)
		y := padTop + chartH
		var sum int64
		for pi, p := range provs {
			c := perDay[day][p]
			if c == 0 {
				continue
			}
			sum += c
			h := float64(c) / float64(max) * chartH
			y -= int(h + 0.5)
			fmt.Fprintf(&b, `<rect x="%d" y="%d" width="%d" height="%d" fill="%s"><title>%s %s: %d</title></rect>`,
				x, y, barW, int(h+0.5), palette[pi%len(palette)], day.Format("2006-01-02"), html.EscapeString(p), c)
		}
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="9" text-anchor="middle">%d</text>`, x+barW/2, y-3, sum)
		fmt.Fprintf(&b, `<text x="%d" y="%d" font-size="9" text-anchor="middle">%s</text>`, x+barW/2, padTop+chartH+13, day.Format("01-02"))
	}
	b.WriteString(`</svg><ul class="legend">`)
	for pi, p := range provs {
		fmt.Fprintf(&b, `<li><span class="sw" style="background:%s"></span>%s</li>`, palette[pi%len(palette)], html.EscapeString(p))
	}
	b.WriteString(`</ul>`)
	return b.String()
}
