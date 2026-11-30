package deploy_test

import (
	"regexp"
	"testing"
)

var (
	tfSNSTypes = regexp.MustCompile(`(?ms)^\s*sns_problem_types\s*=\s*\[(.*?)\]`)
	pySNSTypes = regexp.MustCompile(`(?s)\nSNS_DETAIL_TYPES\s*=\s*\[(.*?)\]`)
)

// TestSNSTypesMatchTerraform: the e2e stack routes the same detail types to
// SNS as the Terraform rules do.
func TestSNSTypesMatchTerraform(t *testing.T) {
	tfMatch := tfSNSTypes.FindStringSubmatch(readFile(t, "terraform/eventbridge.tf"))
	if tfMatch == nil {
		t.Fatal("eventbridge.tf: sns_problem_types list not found")
	}
	pyMatch := pySNSTypes.FindStringSubmatch(readFile(t, "localstack/deploy.py"))
	if pyMatch == nil {
		t.Fatal("deploy.py: SNS_DETAIL_TYPES list not found")
	}

	tf := extractSet(t, "eventbridge.tf", tfMatch[1])
	py := extractSet(t, "deploy.py", pyMatch[1])

	onlyTF, onlyPy := missingFrom(tf, py), missingFrom(py, tf)
	if len(onlyTF) > 0 || len(onlyPy) > 0 {
		t.Errorf("SNS detail types differ\nin eventbridge.tf but not deploy.py: %v\nin deploy.py but not eventbridge.tf: %v",
			onlyTF, onlyPy)
	}
}
