//! JUnit XML export (`--junit`) for CI gate checks.

use crate::gates::GateVerdict;

/// Renders a [`GateVerdict`] as JUnit XML suitable for GitHub Actions, GitLab CI, and Jenkins.
pub fn render_junit_xml(suite_name: &str, verdict: &GateVerdict) -> String {
    let total = verdict.checks.len();
    let failures = verdict.checks.iter().filter(|c| !c.passed).count();
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <testsuites>\n\
           <testsuite name=\"{}\" tests=\"{total}\" failures=\"{failures}\">\n",
        escape_xml(suite_name)
    );
    for check in &verdict.checks {
        if check.passed {
            xml.push_str(&format!(
                "    <testcase classname=\"parqscope.gate\" name=\"{}\"/>\n",
                escape_xml(&check.rule)
            ));
        } else {
            xml.push_str(&format!(
                "    <testcase classname=\"parqscope.gate\" name=\"{}\">\n\
                       <failure message=\"{}\">{}</failure>\n\
                     </testcase>\n",
                escape_xml(&check.rule),
                escape_xml(&check.message),
                escape_xml(&check.message)
            ));
        }
    }
    xml.push_str("  </testsuite>\n</testsuites>\n");
    xml
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
