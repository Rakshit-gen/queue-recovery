package main

import (
	"bytes"
	_ "embed"
	"html/template"
)

//go:embed dashboard.html
var dashboardSource string

func writeHTML(path string, report benchmarkReport) error {
	tmpl, err := template.New("report").Parse(dashboardSource)
	if err != nil {
		return err
	}
	var html bytes.Buffer
	if err := tmpl.Execute(&html, report); err != nil {
		return err
	}
	return writeOutput(path, html.Bytes())
}
