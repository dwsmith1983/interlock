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

// TestJobAndSensorProblemsRouted: JOB_CANCELLED, JOB_OUTCOME_UNKNOWN and
// SENSOR_INVALID go to Slack and to the SNS topics of the pipeline's level, in
// Terraform and in the e2e stack.
func TestJobAndSensorProblemsRouted(t *testing.T) {
	tf, py := readFile(t, "terraform/eventbridge.tf"), readFile(t, "localstack/deploy.py")
	for _, l := range []struct {
		name, src string
		re        *regexp.Regexp
	}{
		{"eventbridge.tf alert_events", alertRuleBlock.FindString(tf), tfDetailTypes},
		{"eventbridge.tf sns_problem_types", tf, tfSNSTypes},
		{"deploy.py ALERT_DETAIL_TYPES", py, pyAlertTypes},
		{"deploy.py SNS_DETAIL_TYPES", py, pySNSTypes},
	} {
		m := l.re.FindStringSubmatch(l.src)
		if len(m) < 2 {
			t.Fatalf("%s: list not found", l.name)
		}
		set := extractSet(t, l.name, m[1])
		for _, typ := range []string{"JOB_CANCELLED", "JOB_OUTCOME_UNKNOWN", "SENSOR_INVALID"} {
			if !set[typ] {
				t.Errorf("%s: %s not listed", l.name, typ)
			}
		}
	}
}

// TestJobRunningLongSlackOnly: JOB_RUNNING_LONG is a warning, sent to Slack
// and never paged, in Terraform and in the e2e stack.
func TestJobRunningLongSlackOnly(t *testing.T) {
	tf, py := readFile(t, "terraform/eventbridge.tf"), readFile(t, "localstack/deploy.py")
	for _, l := range []struct {
		name, src string
		re        *regexp.Regexp
		want      bool
	}{
		{"eventbridge.tf alert_events", alertRuleBlock.FindString(tf), tfDetailTypes, true},
		{"deploy.py ALERT_DETAIL_TYPES", py, pyAlertTypes, true},
		{"eventbridge.tf sns_problem_types", tf, tfSNSTypes, false},
		{"deploy.py SNS_DETAIL_TYPES", py, pySNSTypes, false},
	} {
		m := l.re.FindStringSubmatch(l.src)
		if len(m) < 2 {
			t.Fatalf("%s: list not found", l.name)
		}
		if got := extractSet(t, l.name, m[1])["JOB_RUNNING_LONG"]; got != l.want {
			t.Errorf("%s: JOB_RUNNING_LONG listed = %v, want %v", l.name, got, l.want)
		}
	}
}
