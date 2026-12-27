package main

import (
	_ "embed"

	"github.com/santhosh-tekuri/jsonschema/v5"
	"gopkg.in/yaml.v3"
)

//go:embed schema.json
var schemaText string

func validate(raw []byte) error {
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}
	s, err := jsonschema.CompileString("schema.json", schemaText)
	if err != nil {
		return err
	}
	return s.Validate(doc)
}
