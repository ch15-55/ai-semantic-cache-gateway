package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// CompleteWorkflowLimit rejects lossy YAML float-to-int capacity conversion.
type CompleteWorkflowLimit int

func (limit *CompleteWorkflowLimit) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
		return fmt.Errorf("cache.l3.complete_lookup_max_workflows must be an integer")
	}
	var value int
	if err := node.Decode(&value); err != nil {
		return err
	}
	*limit = CompleteWorkflowLimit(value)
	return nil
}
