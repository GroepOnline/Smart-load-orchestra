package main

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

var errWorkflowJobIfSkipped = errors.New("workflow job skipped by exact deterministic if condition")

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
	return isWorkflowIfIdentifierStart(ch) || ch >= '0' && ch <= '9' || ch == '.'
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
		return false
	}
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

type workflowIfValueKind int

const (
	workflowIfValueNull workflowIfValueKind = iota
	workflowIfValueBool
	workflowIfValueString
)

type workflowIfValue struct {
	kind    workflowIfValueKind
	boolv   bool
	stringv string
}

func evaluateWorkflowIfExpression(node *workflowIfNode, event directTriggerEvent) (bool, error) {
	value, err := evalWorkflowIfNode(node, event)
	if err != nil {
		return false, err
	}
	return workflowIfTruthy(value), nil
}

func evalWorkflowIfNode(node *workflowIfNode, event directTriggerEvent) (workflowIfValue, error) {
	switch node.kind {
	case workflowIfNodeStringLiteral:
		return workflowIfValue{kind: workflowIfValueString, stringv: node.value}, nil
	case workflowIfNodeBoolLiteral:
		return workflowIfValue{kind: workflowIfValueBool, boolv: node.value == "true"}, nil
	case workflowIfNodeNullLiteral:
		return workflowIfValue{kind: workflowIfValueNull}, nil
	case workflowIfNodeContext:
		return workflowIfContextValue(node.value, event)
	case workflowIfNodeNot:
		return evalWorkflowIfNot(node, event)
	case workflowIfNodeAnd, workflowIfNodeOr:
		return evalWorkflowIfLogical(node, event)
	case workflowIfNodeEqual, workflowIfNodeNotEqual:
		return evalWorkflowIfEquality(node, event)
	case workflowIfNodeStartsWith:
		return evalWorkflowIfStartsWith(node, event)
	default:
		return workflowIfValue{}, errors.New("workflow if expression contains an unknown node")
	}
}

func workflowIfContextValue(path string, event directTriggerEvent) (workflowIfValue, error) {
	switch path {
	case "github.event_name":
		return workflowIfValue{kind: workflowIfValueString, stringv: event.Event}, nil
	case "github.repository":
		return workflowIfValue{kind: workflowIfValueString, stringv: event.Repo}, nil
	case "github.ref":
		return workflowIfValue{kind: workflowIfValueString, stringv: portableWorkflowGitHubRef(event)}, nil
	case "github.event.pull_request.draft":
		return workflowIfPullRequestDraftValue(event)
	case "github.event.pull_request.head.repo.full_name":
		return workflowIfPullRequestHeadRepositoryValue(event), nil
	default:
		return workflowIfValue{}, fmt.Errorf("workflow if context %q is unsupported for deterministic source-event evaluation", path)
	}
}

func workflowIfPullRequestDraftValue(event directTriggerEvent) (workflowIfValue, error) {
	if event.Event != "pull_request" {
		return workflowIfValue{kind: workflowIfValueNull}, nil
	}
	if event.Draft == nil {
		return workflowIfValue{}, errors.New("workflow if draft expression requires exact pull_request draft provenance")
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: *event.Draft}, nil
}

func workflowIfPullRequestHeadRepositoryValue(event directTriggerEvent) workflowIfValue {
	if event.Event != "pull_request" {
		return workflowIfValue{kind: workflowIfValueNull}
	}
	return workflowIfValue{kind: workflowIfValueString, stringv: event.Repo}
}

func evalWorkflowIfNot(node *workflowIfNode, event directTriggerEvent) (workflowIfValue, error) {
	value, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: !workflowIfTruthy(value)}, nil
}

func evalWorkflowIfLogical(node *workflowIfNode, event directTriggerEvent) (workflowIfValue, error) {
	left, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	right, err := evalWorkflowIfNode(node.right, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	if node.kind == workflowIfNodeAnd {
		return workflowIfValue{kind: workflowIfValueBool, boolv: workflowIfTruthy(left) && workflowIfTruthy(right)}, nil
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: workflowIfTruthy(left) || workflowIfTruthy(right)}, nil
}

func evalWorkflowIfEquality(node *workflowIfNode, event directTriggerEvent) (workflowIfValue, error) {
	left, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	right, err := evalWorkflowIfNode(node.right, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	equal := workflowIfLooseEqual(left, right)
	if node.kind == workflowIfNodeNotEqual {
		equal = !equal
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: equal}, nil
}

func evalWorkflowIfStartsWith(node *workflowIfNode, event directTriggerEvent) (workflowIfValue, error) {
	search, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	prefix, err := evalWorkflowIfNode(node.right, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	haystack := strings.ToLower(workflowIfStringCast(search))
	needle := strings.ToLower(workflowIfStringCast(prefix))
	return workflowIfValue{kind: workflowIfValueBool, boolv: strings.HasPrefix(haystack, needle)}, nil
}

func workflowIfTruthy(value workflowIfValue) bool {
	switch value.kind {
	case workflowIfValueBool:
		return value.boolv
	case workflowIfValueString:
		return value.stringv != ""
	default:
		return false
	}
}

var workflowIfJSONNumberPattern = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$`)

func workflowIfLooseEqual(left, right workflowIfValue) bool {
	if left.kind == right.kind {
		return workflowIfSameTypeEqual(left, right)
	}
	leftNumber := workflowIfNumberCoercion(left)
	rightNumber := workflowIfNumberCoercion(right)
	if math.IsNaN(leftNumber) || math.IsNaN(rightNumber) {
		return false
	}
	return leftNumber == rightNumber
}

func workflowIfSameTypeEqual(left, right workflowIfValue) bool {
	switch left.kind {
	case workflowIfValueNull:
		return true
	case workflowIfValueBool:
		return left.boolv == right.boolv
	default:
		return strings.EqualFold(left.stringv, right.stringv)
	}
}

func workflowIfNumberCoercion(value workflowIfValue) float64 {
	switch value.kind {
	case workflowIfValueNull:
		return 0
	case workflowIfValueBool:
		if value.boolv {
			return 1
		}
		return 0
	default:
		if value.stringv == "" {
			return 0
		}
		if !workflowIfJSONNumberPattern.MatchString(value.stringv) {
			return math.NaN()
		}
		number, err := strconv.ParseFloat(value.stringv, 64)
		if err != nil {
			return math.NaN()
		}
		return number
	}
}

func workflowIfStringCast(value workflowIfValue) string {
	switch value.kind {
	case workflowIfValueNull:
		return ""
	case workflowIfValueBool:
		if value.boolv {
			return "true"
		}
		return "false"
	default:
		return value.stringv
	}
}
