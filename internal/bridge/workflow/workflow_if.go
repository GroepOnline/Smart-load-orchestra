package workflow

import (
	"errors"
	"fmt"
	"strings"
)

var ErrWorkflowJobIfSkipped = errors.New("workflow job skipped by exact deterministic if condition")

type workflowIfTokenKind int

const (
	workflowIfTokenEOF workflowIfTokenKind = iota
	workflowIfTokenIdentifier
	workflowIfTokenString
	workflowIfTokenLParen
	workflowIfTokenRParen
	workflowIfTokenComma
	workflowIfTokenNot
	workflowIfTokenEqual
	workflowIfTokenNotEqual
	workflowIfTokenAnd
	workflowIfTokenOr
)

type workflowIfToken struct {
	kind  workflowIfTokenKind
	value string
}

func lexWorkflowIfExpression(input string) ([]workflowIfToken, error) {
	tokens := make([]workflowIfToken, 0, len(input)/2+1)
	for i := 0; i < len(input); {
		if input[i] == ' ' || input[i] == '\t' || input[i] == '\r' || input[i] == '\n' {
			i++
			continue
		}
		token, next, err := scanWorkflowIfToken(input, i)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, token)
		i = next
	}
	return append(tokens, workflowIfToken{kind: workflowIfTokenEOF}), nil
}

func scanWorkflowIfToken(input string, start int) (workflowIfToken, int, error) {
	if token, next, ok := scanWorkflowIfPunctuation(input[start], start); ok {
		return token, next, nil
	}
	if input[start] == '\'' {
		return scanWorkflowIfString(input, start)
	}
	if token, next, ok, err := scanWorkflowIfOperator(input, start); ok || err != nil {
		return token, next, err
	}
	if isWorkflowIfIdentifierStart(input[start]) {
		return scanWorkflowIfIdentifier(input, start)
	}
	return workflowIfToken{}, start, fmt.Errorf("workflow if expression has unsupported token at byte %d", start)
}

func scanWorkflowIfPunctuation(ch byte, start int) (workflowIfToken, int, bool) {
	switch ch {
	case '(':
		return workflowIfToken{kind: workflowIfTokenLParen}, start + 1, true
	case ')':
		return workflowIfToken{kind: workflowIfTokenRParen}, start + 1, true
	case ',':
		return workflowIfToken{kind: workflowIfTokenComma}, start + 1, true
	default:
		return workflowIfToken{}, start, false
	}
}

func scanWorkflowIfOperator(input string, start int) (workflowIfToken, int, bool, error) {
	ch := input[start]
	hasNext := start+1 < len(input)
	next := byte(0)
	if hasNext {
		next = input[start+1]
	}
	switch ch {
	case '!':
		if hasNext && next == '=' {
			return workflowIfToken{kind: workflowIfTokenNotEqual}, start + 2, true, nil
		}
		return workflowIfToken{kind: workflowIfTokenNot}, start + 1, true, nil
	case '=':
		if hasNext && next == '=' {
			return workflowIfToken{kind: workflowIfTokenEqual}, start + 2, true, nil
		}
	case '&':
		if hasNext && next == '&' {
			return workflowIfToken{kind: workflowIfTokenAnd}, start + 2, true, nil
		}
	case '|':
		if hasNext && next == '|' {
			return workflowIfToken{kind: workflowIfTokenOr}, start + 2, true, nil
		}
	default:
		return workflowIfToken{}, start, false, nil
	}
	return workflowIfToken{}, start, true, fmt.Errorf("workflow if expression has unsupported operator at byte %d", start)
}

func scanWorkflowIfString(input string, start int) (workflowIfToken, int, error) {
	var out strings.Builder
	for i := start + 1; i < len(input); i++ {
		if input[i] != '\'' {
			if input[i] == '\x00' {
				return workflowIfToken{}, start, errors.New("workflow if string contains NUL")
			}
			out.WriteByte(input[i])
			continue
		}
		if i+1 < len(input) && input[i+1] == '\'' {
			out.WriteByte('\'')
			i++
			continue
		}
		return workflowIfToken{kind: workflowIfTokenString, value: out.String()}, i + 1, nil
	}
	return workflowIfToken{}, start, errors.New("workflow if string is unterminated")
}

func isWorkflowIfIdentifierStart(ch byte) bool {
	return ch == '_' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
}

func isWorkflowIfIdentifierPart(ch byte) bool {
	return isWorkflowIfIdentifierStart(ch) || ch >= '0' && ch <= '9' || ch == '.' || ch == '-'
}

func scanWorkflowIfIdentifier(input string, start int) (workflowIfToken, int, error) {
	end := start + 1
	for end < len(input) && isWorkflowIfIdentifierPart(input[end]) {
		end++
	}
	return workflowIfToken{kind: workflowIfTokenIdentifier, value: input[start:end]}, end, nil
}

type workflowIfNodeKind int

const (
	workflowIfNodeStringLiteral workflowIfNodeKind = iota
	workflowIfNodeBoolLiteral
	workflowIfNodeNullLiteral
	workflowIfNodeContext
	workflowIfNodeNot
	workflowIfNodeAnd
	workflowIfNodeOr
	workflowIfNodeEqual
	workflowIfNodeNotEqual
	workflowIfNodeStartsWith
)

type workflowIfNode struct {
	kind  workflowIfNodeKind
	value string
	left  *workflowIfNode
	right *workflowIfNode
}

type workflowIfParser struct {
	tokens []workflowIfToken
	pos    int
}

func parseWorkflowIfExpression(input string) (*workflowIfNode, error) {
	tokens, err := lexWorkflowIfExpression(input)
	if err != nil {
		return nil, err
	}
	parser := &workflowIfParser{tokens: tokens}
	root, err := parser.parseOr(0)
	if err != nil {
		return nil, err
	}
	if parser.peek().kind != workflowIfTokenEOF {
		return nil, errors.New("workflow if expression has trailing input")
	}
	return root, nil
}

func (p *workflowIfParser) peek() workflowIfToken {
	return p.tokens[p.pos]
}

func (p *workflowIfParser) consume(kind workflowIfTokenKind) bool {
	if p.peek().kind != kind {
		return false
	}
	p.pos++
	return true
}

func (p *workflowIfParser) parseOr(depth int) (*workflowIfNode, error) {
	left, err := p.parseAnd(depth)
	if err != nil {
		return nil, err
	}
	for p.consume(workflowIfTokenOr) {
		right, err := p.parseAnd(depth)
		if err != nil {
			return nil, err
		}
		left = &workflowIfNode{kind: workflowIfNodeOr, left: left, right: right}
	}
	return left, nil
}

func (p *workflowIfParser) parseAnd(depth int) (*workflowIfNode, error) {
	left, err := p.parseEquality(depth)
	if err != nil {
		return nil, err
	}
	for p.consume(workflowIfTokenAnd) {
		right, err := p.parseEquality(depth)
		if err != nil {
			return nil, err
		}
		left = &workflowIfNode{kind: workflowIfNodeAnd, left: left, right: right}
	}
	return left, nil
}

func (p *workflowIfParser) parseEquality(depth int) (*workflowIfNode, error) {
	left, err := p.parseUnary(depth)
	if err != nil {
		return nil, err
	}
	for {
		var kind workflowIfNodeKind
		if p.consume(workflowIfTokenEqual) {
			kind = workflowIfNodeEqual
		} else if p.consume(workflowIfTokenNotEqual) {
			kind = workflowIfNodeNotEqual
		} else {
			return left, nil
		}
		right, err := p.parseUnary(depth)
		if err != nil {
			return nil, err
		}
		left = &workflowIfNode{kind: kind, left: left, right: right}
	}
}

func (p *workflowIfParser) parseUnary(depth int) (*workflowIfNode, error) {
	if depth > maxWorkflowYAMLDepth {
		return nil, errors.New("workflow if expression exceeds the bounded nesting depth")
	}
	if p.consume(workflowIfTokenNot) {
		child, err := p.parseUnary(depth + 1)
		if err != nil {
			return nil, err
		}
		return &workflowIfNode{kind: workflowIfNodeNot, left: child}, nil
	}
	return p.parsePrimary(depth)
}

func (p *workflowIfParser) parsePrimary(depth int) (*workflowIfNode, error) {
	token := p.peek()
	switch token.kind {
	case workflowIfTokenString:
		p.pos++
		return &workflowIfNode{kind: workflowIfNodeStringLiteral, value: token.value}, nil
	case workflowIfTokenLParen:
		p.pos++
		inner, err := p.parseOr(depth + 1)
		if err != nil {
			return nil, err
		}
		if !p.consume(workflowIfTokenRParen) {
			return nil, errors.New("workflow if expression is missing a closing parenthesis")
		}
		return inner, nil
	case workflowIfTokenIdentifier:
		p.pos++
		return p.parseIdentifierExpression(token.value, depth)
	default:
		return nil, fmt.Errorf("workflow if expression expected a literal, context or parenthesis at token %d", p.pos)
	}
}

func (p *workflowIfParser) parseIdentifierExpression(identifier string, depth int) (*workflowIfNode, error) {
	switch identifier {
	case "true", "false":
		return &workflowIfNode{kind: workflowIfNodeBoolLiteral, value: identifier}, nil
	case "null":
		return &workflowIfNode{kind: workflowIfNodeNullLiteral}, nil
	case "startsWith":
		return p.parseStartsWith(depth)
	}
	if !supportedWorkflowIfContext(identifier) {
		return nil, fmt.Errorf("workflow if context %q is unsupported for deterministic source-event evaluation", identifier)
	}
	return &workflowIfNode{kind: workflowIfNodeContext, value: identifier}, nil
}

func supportedWorkflowIfContext(path string) bool {
	switch path {
	case "github.event_name",
		"github.repository",
		"github.ref",
		"github.event.pull_request.draft",
		"github.event.pull_request.head.repo.full_name":
		return true
	default:
		return validWorkflowIfDynamicContext(path, "matrix") ||
			validWorkflowIfDynamicContext(path, "strategy") ||
			validWorkflowIfDynamicContext(path, "needs")
	}
}

func validWorkflowIfDynamicContext(path, prefix string) bool {
	rest, ok := strings.CutPrefix(path, prefix+".")
	if !ok || rest == "" {
		return false
	}
	parts := strings.Split(rest, ".")
	if len(parts) > 4 {
		return false
	}
	for _, part := range parts {
		if !validWorkflowIfContextSegment(part) {
			return false
		}
	}
	return true
}

func validWorkflowIfContextSegment(segment string) bool {
	if segment == "" {
		return false
	}
	for i := 0; i < len(segment); i++ {
		c := segment[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if i > 0 && !isLetter && !isDigit && c != '-' {
			return false
		}
	}
	return true
}

func (p *workflowIfParser) parseStartsWith(depth int) (*workflowIfNode, error) {
	if !p.consume(workflowIfTokenLParen) {
		return nil, errors.New("workflow if startsWith requires an argument list")
	}
	search, err := p.parseOr(depth + 1)
	if err != nil {
		return nil, err
	}
	if !p.consume(workflowIfTokenComma) {
		return nil, errors.New("workflow if startsWith requires exactly two arguments")
	}
	prefix, err := p.parseOr(depth + 1)
	if err != nil {
		return nil, err
	}
	if !p.consume(workflowIfTokenRParen) {
		return nil, errors.New("workflow if startsWith requires exactly two arguments")
	}
	return &workflowIfNode{kind: workflowIfNodeStartsWith, left: search, right: prefix}, nil
}
