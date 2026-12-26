// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package shellvalidator

import (
	"strings"
	"testing"
)

func TestValidateRejectsProhibitedCommands(t *testing.T) {
	tests := []string{
		"sudo id",
		"/usr/bin/sudo id",
		"echo ok; rm -rf /tmp/example",
		"ip addr",
		"cd ..",
		"cd /",
		"eval 'echo unsafe'",
		"bash -c 'echo unsafe'",
		"sh -lc 'echo unsafe'",
		"echo $(curl https://example.invalid)",
		"echo $(base64 -d payload.txt)",
		`"$COMMAND"`,
		"command sudo id",
		"find . -exec sudo id \\;",
	}
	for _, script := range tests {
		t.Run(script, func(t *testing.T) {
			if err := Validate(script); err == nil {
				t.Fatalf("Validate(%q) unexpectedly succeeded", script)
			}
		})
	}
}

func TestValidateAllowsOrdinaryScripts(t *testing.T) {
	tests := []string{
		"echo hello",
		"printf '%s\\n' hello",
		"mkdir -p /tmp/runwisp-output",
		"if test -f input.txt; then cat input.txt; fi",
		"for file in *.log; do echo \"$file\"; done",
		"echo \"$(date +%Y-%m-%d)\"",
	}
	for _, script := range tests {
		t.Run(script, func(t *testing.T) {
			if err := Validate(script); err != nil {
				t.Fatalf("Validate(%q) returned unexpected error: %v", script, err)
			}
		})
	}
}

func TestValidateRejectsInvalidSyntax(t *testing.T) {
	err := Validate("if then")
	if err == nil || !strings.Contains(err.Error(), "invalid shell syntax") {
		t.Fatalf("expected a shell syntax error, got %v", err)
	}
}

func TestValidateRejectsNestedShellExecution(t *testing.T) {
	for _, script := range []string{
		"bash -c true",
		"bash -lc true",
		"bash -xec true",
		"bash \"$FLAGS\" script.sh",
		"bash script.sh",
		"printf \"echo unsafe\" | bash",
		"sh --command true",
		"sh \"-c\" true",
		"busybox sh -c true",
	} {
		if err := Validate(script); err == nil {
			t.Errorf("Validate(%q) unexpectedly succeeded", script)
		}
	}
}

func TestValidateErrorIncludesOffendingSourceLine(t *testing.T) {
	script := "echo starting\npg_dump -U postgres mydb\nsudo rm -f /tmp/old-backup\necho finished"

	err := Validate(script)
	if err == nil {
		t.Fatal("expected validation error")
	}

	for _, expected := range []string{
		"line 3",
		"prohibited command \"sudo\"",
		"source: sudo rm -f /tmp/old-backup",
	} {
		if !strings.Contains(err.Error(), expected) {
			t.Errorf("validation error %q does not contain %q", err, expected)
		}
	}
}

func TestValidateSyntaxErrorIncludesOffendingSourceLine(t *testing.T) {
	script := "echo starting\nif then\necho finished"

	err := Validate(script)
	if err == nil {
		t.Fatal("expected syntax validation error")
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Errorf("expected syntax error to include line 2, got %q", err)
	}
	if !strings.Contains(err.Error(), "source: if then") {
		t.Errorf("expected syntax error to include source line, got %q", err)
	}
}
