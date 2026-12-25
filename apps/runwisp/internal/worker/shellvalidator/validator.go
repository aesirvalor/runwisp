// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

// Package shellvalidator performs static validation of dispatched Bash scripts.
// It is a policy gate, not an operating-system sandbox.
package shellvalidator

import (
	"fmt"
	"path/filepath"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// Validate parses script as Bash and rejects syntax that cannot be safely
// inspected, prohibited commands, and nested sh/bash -c execution.
func Validate(script string) error {
	if strings.TrimSpace(script) == "" {
		return fmt.Errorf("script is empty")
	}

	file, err := syntax.NewParser(syntax.Variant(syntax.LangBash)).Parse(strings.NewReader(script), "dispatch")
	if err != nil {
		return fmt.Errorf("invalid shell syntax: %w", err)
	}

	var validationErr error
	syntax.Walk(file, func(node syntax.Node) bool {
		if validationErr != nil {
			return false
		}
		call, ok := node.(*syntax.CallExpr)
		if !ok {
			return true
		}
		if len(call.Args) == 0 {
			return true
		}

		command := call.Args[0].Lit()
		if command == "" {
			validationErr = fmt.Errorf("dynamic command name is not allowed")
			return false
		}
		name := filepath.Base(command)
		if BlockedCommand(name) {
			validationErr = fmt.Errorf("prohibited command %q", name)
			return false
		}
		if (name == "sh" || name == "bash") && hasCommandStringFlag(call.Args[1:]) {
			validationErr = fmt.Errorf("%s -c execution is not allowed", name)
			return false
		}
		return true
	})
	return validationErr
}

func hasCommandStringFlag(args []*syntax.Word) bool {
	for _, arg := range args {
		value, literal := staticWordValue(arg)
		if !literal {
			return true
		}
		if value == "--command" || value == "--command-string" || strings.HasPrefix(value, "--command=") {
			return true
		}
		if strings.HasPrefix(value, "-") && !strings.HasPrefix(value, "--") &&
			strings.Contains(value[1:], "c") {
			return true
		}
	}
	return false
}

func staticWordValue(word *syntax.Word) (string, bool) {
	var value strings.Builder
	var appendParts func([]syntax.WordPart) bool
	appendParts = func(parts []syntax.WordPart) bool {
		for _, part := range parts {
			switch part := part.(type) {
			case *syntax.Lit:
				value.WriteString(part.Value)
			case *syntax.SglQuoted:
				value.WriteString(part.Value)
			case *syntax.DblQuoted:
				if !appendParts(part.Parts) { return false }
			default:
				return false
			}
		}
		return true
	}
	if word == nil || !appendParts(word.Parts) {
		return "", false
	}
	return value.String(), true
}
