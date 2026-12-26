// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

// Package shellvalidator performs static validation of dispatched Bash scripts.
// It is a policy gate, not an operating-system sandbox.
package shellvalidator

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// Validate parses script as Bash and rejects dynamic command names, prohibited
// commands, and nested shell interpreter invocations. Errors include the
// source line that triggered the validation failure.
func Validate(script string) error {
	if strings.TrimSpace(script) == "" {
		return fmt.Errorf("script is empty")
	}

	file, err := syntax.NewParser(syntax.Variant(syntax.LangBash)).Parse(strings.NewReader(script), "dispatch")
	if err != nil {
		var parseErr syntax.ParseError
		if errors.As(err, &parseErr) {
			return validationError(script, int(parseErr.Pos.Line()))
		}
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

		line := int(call.Pos().Line())
		command := call.Args[0].Lit()
		if command == "" {
			validationErr = validationError(script, line)
			return false
		}
		name := filepath.Base(command)
		if BlockedCommand(name) {
			validationErr = validationError(script, line)
			return false
		}
		return true
	})
	return validationErr
}

func validationError(script string, line int) error {
	if line < 1 {
		return fmt.Errorf("script validation failed")
	}
	lines := strings.Split(script, "\n")
	if line > len(lines) {
		return fmt.Errorf("line %d: err :", line)
	}
	source := strings.TrimSuffix(lines[line-1], "\r")
	return fmt.Errorf("line %d: err : %s", line, source)
}
