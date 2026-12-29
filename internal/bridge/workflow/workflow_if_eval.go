package workflow

import (
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"math"
	"regexp"
	"strconv"
	"strings"
)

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

func evaluateWorkflowIfExpression(node *workflowIfNode, event policy.DirectTriggerEvent) (bool, error) {
	value, err := evalWorkflowIfNode(node, event)
	if err != nil {
		return false, err
	}
	return workflowIfTruthy(value), nil
}

func evalWorkflowIfNode(node *workflowIfNode, event policy.DirectTriggerEvent) (workflowIfValue, error) {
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

func workflowIfContextValue(path string, event policy.DirectTriggerEvent) (workflowIfValue, error) {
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

func workflowIfPullRequestDraftValue(event policy.DirectTriggerEvent) (workflowIfValue, error) {
	if event.Event != "pull_request" {
		return workflowIfValue{kind: workflowIfValueNull}, nil
	}
	if event.Draft == nil {
		return workflowIfValue{}, errors.New("workflow if draft expression requires exact pull_request draft provenance")
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: *event.Draft}, nil
}

func workflowIfPullRequestHeadRepositoryValue(event policy.DirectTriggerEvent) workflowIfValue {
	if event.Event != "pull_request" {
		return workflowIfValue{kind: workflowIfValueNull}
	}
	return workflowIfValue{kind: workflowIfValueString, stringv: event.Repo}
}

func evalWorkflowIfNot(node *workflowIfNode, event policy.DirectTriggerEvent) (workflowIfValue, error) {
	value, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	return workflowIfValue{kind: workflowIfValueBool, boolv: !workflowIfTruthy(value)}, nil
}

func evalWorkflowIfLogical(node *workflowIfNode, event policy.DirectTriggerEvent) (workflowIfValue, error) {
	left, err := evalWorkflowIfNode(node.left, event)
	if err != nil {
		return workflowIfValue{}, err
	}
	leftTruthy := workflowIfTruthy(left)
	if node.kind == workflowIfNodeAnd && !leftTruthy {
		return left, nil
	}
	if node.kind == workflowIfNodeOr && leftTruthy {
		return left, nil
	}
	return evalWorkflowIfNode(node.right, event)
}

func evalWorkflowIfEquality(node *workflowIfNode, event policy.DirectTriggerEvent) (workflowIfValue, error) {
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

func evalWorkflowIfStartsWith(node *workflowIfNode, event policy.DirectTriggerEvent) (workflowIfValue, error) {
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
