package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
)

var workflowIntPattern = regexp.MustCompile(`^-?\d+$`)

// workflowRawOutput 是一项来自任务 outputs 文档的值，附带来源信息用于日志。
type workflowRawOutput struct {
	Value  any
	NodeID int
	TaskID int
}

type workflowInputCandidate struct {
	Value  any
	Mode   db.WorkflowEdgeInputMode
	EdgeID int
	Key    string
	NodeID int
	TaskID int
}

type workflowGraphView struct {
	nodesByID    map[int]db.WorkflowNode
	orderedNodes []db.WorkflowNode
	incoming     map[int][]db.WorkflowEdge
}

func buildWorkflowGraphView(graph db.WorkflowTemplate) workflowGraphView {
	view := workflowGraphView{
		nodesByID:    make(map[int]db.WorkflowNode, len(graph.Nodes)),
		orderedNodes: append([]db.WorkflowNode{}, graph.Nodes...),
		incoming:     make(map[int][]db.WorkflowEdge),
	}
	note := make(map[int]bool)
	for _, node := range graph.Nodes {
		view.nodesByID[node.ID] = node
		if node.EffectiveKind() == db.WorkflowNodeNoteKind {
			note[node.ID] = true
		}
	}
	for _, edge := range graph.Edges {
		if note[edge.SourceNodeID] || note[edge.DestinationNodeID] {
			continue
		}
		if _, ok := view.nodesByID[edge.SourceNodeID]; !ok {
			continue
		}
		if _, ok := view.nodesByID[edge.DestinationNodeID]; !ok {
			continue
		}
		view.incoming[edge.DestinationNodeID] = append(view.incoming[edge.DestinationNodeID], edge)
	}
	for id := range view.incoming {
		edges := view.incoming[id]
		sort.SliceStable(edges, func(i, j int) bool {
			return edges[i].ID < edges[j].ID
		})
		view.incoming[id] = edges
	}
	return view
}

type workflowInputResolver struct {
	svc             *workflowService
	projectID       int
	run             db.WorkflowRun
	graph           workflowGraphView
	tasksByNode     map[int]*db.Task
	approvalsByNode map[int]*db.WorkflowApproval
	delaysByNode    map[int]*db.WorkflowDelay
	templates       map[int]db.Template
}

type workflowInputResolution struct {
	environment string
	lines       []string
	failures    []string
}

func (r *workflowInputResolver) getTemplate(templateID int) (db.Template, error) {
	if tpl, ok := r.templates[templateID]; ok {
		return tpl, nil
	}
	if r.svc.templateReceiver == nil {
		return db.Template{}, fmt.Errorf("workflow template receiver is not configured")
	}
	tpl, err := r.svc.templateReceiver.GetTemplate(r.projectID, templateID)
	if err != nil {
		return db.Template{}, err
	}
	r.templates[templateID] = tpl
	return tpl, nil
}

func decodeWorkflowJSONObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	if out == nil {
		out = map[string]any{}
	}
	return out, nil
}

// parseWorkflowArtifacts parses the {values, skipped} document stored on a task.
func parseWorkflowArtifacts(document *string) (map[string]any, error) {
	if document == nil || strings.TrimSpace(*document) == "" {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(*document))
	dec.UseNumber()
	var doc struct {
		Values map[string]any `json:"values"`
	}
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if doc.Values == nil {
		return map[string]any{}, nil
	}
	return doc.Values, nil
}

func (r *workflowInputResolver) outcomeFor(nodeID int) (workflowNodeOutcome, bool) {
	node, ok := r.graph.nodesByID[nodeID]
	if !ok {
		return workflowOutcomeActive, false
	}
	switch node.EffectiveKind() {
	case db.WorkflowNodeTaskKind:
		task := r.tasksByNode[nodeID]
		if task == nil {
			return workflowOutcomeActive, false
		}
		if task.Status.IsFinished() {
			if task.Status == task_logger.TaskSuccessStatus {
				return workflowOutcomeSuccess, true
			}
			return workflowOutcomeFailure, true
		}
		return workflowOutcomeActive, true
	case db.WorkflowNodeApprovalKind:
		ap := r.approvalsByNode[nodeID]
		if ap == nil {
			return workflowOutcomeActive, false
		}
		switch ap.Status {
		case db.WorkflowApprovalApproved:
			return workflowOutcomeSuccess, true
		case db.WorkflowApprovalRejected:
			return workflowOutcomeFailure, true
		default:
			return workflowOutcomeActive, true
		}
	case db.WorkflowNodeDelayKind:
		dl := r.delaysByNode[nodeID]
		if dl == nil {
			return workflowOutcomeActive, false
		}
		switch dl.Status {
		case db.WorkflowDelaySuccess:
			return workflowOutcomeSuccess, true
		case db.WorkflowDelayStopped:
			return workflowOutcomeFailure, true
		default:
			return workflowOutcomeActive, true
		}
	default:
		return workflowOutcomeActive, false
	}
}

func (r *workflowInputResolver) rawOutputs(nodeID int, visited map[int]bool) map[string]workflowRawOutput {
	node, ok := r.graph.nodesByID[nodeID]
	if !ok {
		return nil
	}
	switch node.EffectiveKind() {
	case db.WorkflowNodeTaskKind:
		task := r.tasksByNode[nodeID]
		if task == nil || task.Status != task_logger.TaskSuccessStatus || task.Artifacts == nil {
			return nil
		}
		values, err := parseWorkflowArtifacts(task.Artifacts)
		if err != nil {
			return nil
		}
		out := make(map[string]workflowRawOutput, len(values))
		for k, v := range values {
			out[k] = workflowRawOutput{Value: v, NodeID: nodeID, TaskID: task.ID}
		}
		return out
	case db.WorkflowNodeApprovalKind, db.WorkflowNodeDelayKind:
		if visited[nodeID] {
			return nil
		}
		visited[nodeID] = true
		defer delete(visited, nodeID)
		var merged map[string]workflowRawOutput
		for _, edge := range r.graph.incoming[nodeID] {
			outcome, ok := r.outcomeFor(edge.SourceNodeID)
			if !ok || outcome == workflowOutcomeActive {
				continue
			}
			if !workflowConditionMatchesOutcome(outcome, edge.Condition) {
				continue
			}
			sub := r.rawOutputs(edge.SourceNodeID, visited)
			if len(sub) == 0 {
				continue
			}
			if merged == nil {
				merged = make(map[string]workflowRawOutput, len(sub))
			}
			for k, v := range sub {
				if _, exists := merged[k]; !exists {
					merged[k] = v
				}
			}
		}
		return merged
	default:
		return nil
	}
}

func (r *workflowInputResolver) resolveTask(node db.WorkflowNode, tpl db.Template) (workflowInputResolution, error) {
	res := workflowInputResolution{}

	var static map[string]any
	if node.TaskParams != nil && strings.TrimSpace(node.TaskParams.Environment) != "" {
		var err error
		static, err = decodeWorkflowJSONObject([]byte(node.TaskParams.Environment))
		if err != nil {
			res.lines = append(res.lines, fmt.Sprintf("Node static environment is not valid JSON and was ignored: %v", err))
			static = nil
		}
	}

	bindings := make(map[string]string, len(node.SurveyInputs))
	for _, binding := range node.SurveyInputs {
		bindings[binding.Var] = binding.WorkflowVar
	}

	tplVars := make(map[string]db.SurveyVar, len(tpl.SurveyVars))
	for _, v := range tpl.SurveyVars {
		tplVars[v.Name] = v
	}

	candidates := make(map[string]workflowInputCandidate)
	losers := make(map[string]int)
	addCandidate := func(varName string, cand workflowInputCandidate) {
		existing, ok := candidates[varName]
		if !ok {
			candidates[varName] = cand
			return
		}
		// explicit 优先；同类按边 id 升序遍历，先到者(更小 id)获胜。
		if cand.Mode == db.WorkflowEdgeInputExplicit && existing.Mode != db.WorkflowEdgeInputExplicit {
			losers[varName]++
			candidates[varName] = cand
			return
		}
		losers[varName]++
	}

	expectedSources := make(map[string][]string)
	for _, edge := range r.graph.incoming[node.ID] {
		mode := edge.EffectiveInputMode()
		if mode == db.WorkflowEdgeInputByName {
			for _, v := range tpl.SurveyVars {
				if v.Type == db.SurveyVarSecret {
					continue
				}
				expectedSources[v.Name] = append(expectedSources[v.Name],
					fmt.Sprintf("output %q of node #%d", v.Name, edge.SourceNodeID))
			}
		} else {
			for _, mapping := range edge.InputMappings {
				if v, ok := tplVars[mapping.Var]; !ok || v.Type == db.SurveyVarSecret {
					continue
				}
				expectedSources[mapping.Var] = append(expectedSources[mapping.Var],
					fmt.Sprintf("output %q of node #%d", mapping.Key, edge.SourceNodeID))
			}
		}

		outcome, hasOutcome := r.outcomeFor(edge.SourceNodeID)
		if !hasOutcome || outcome == workflowOutcomeActive {
			continue
		}
		if !workflowConditionMatchesOutcome(outcome, edge.Condition) {
			continue
		}
		raw := r.rawOutputs(edge.SourceNodeID, map[int]bool{})
		if len(raw) == 0 {
			continue
		}
		switch mode {
		case db.WorkflowEdgeInputByName:
			for _, v := range tpl.SurveyVars {
				if v.Type == db.SurveyVarSecret {
					continue
				}
				out, ok := raw[v.Name]
				if !ok {
					continue
				}
				addCandidate(v.Name, workflowInputCandidate{
					Value: out.Value, Mode: mode, EdgeID: edge.ID, Key: v.Name, NodeID: out.NodeID, TaskID: out.TaskID,
				})
			}
		case db.WorkflowEdgeInputExplicit:
			for _, mapping := range edge.InputMappings {
				v, ok := tplVars[mapping.Var]
				if !ok || v.Type == db.SurveyVarSecret {
					continue
				}
				out, ok := raw[mapping.Key]
				if !ok {
					continue
				}
				addCandidate(mapping.Var, workflowInputCandidate{
					Value: out.Value, Mode: mode, EdgeID: edge.ID, Key: mapping.Key, NodeID: out.NodeID, TaskID: out.TaskID,
				})
			}
		}
	}

	result := make(map[string]any)
	lastFailure := make(map[string]string)

	for _, v := range tpl.SurveyVars {
		if v.Type == db.SurveyVarSecret {
			if v.Required {
				res.failures = append(res.failures,
					fmt.Sprintf("Required variable %q is a secret and can not be provided to a workflow task", v.Name))
			}
			continue
		}

		resolved := false
		if cand, ok := candidates[v.Name]; ok {
			val, err := coerceWorkflowInputValue(v, cand.Value)
			if err == nil && !(v.Required && workflowValueIsEmpty(val)) {
				result[v.Name] = val
				line := fmt.Sprintf("Input %q: output %q of node #%d (task #%d, edge #%d)",
					v.Name, cand.Key, cand.NodeID, cand.TaskID, cand.EdgeID)
				if losers[v.Name] > 0 {
					line += fmt.Sprintf("; %d other edge(s) ignored", losers[v.Name])
				}
				res.lines = append(res.lines, line)
				resolved = true
			} else {
				reason := "value does not fit the variable type"
				if err != nil {
					reason = err.Error()
				} else if workflowValueIsEmpty(val) {
					reason = "empty value"
				}
				res.lines = append(res.lines, fmt.Sprintf(
					"Input %q: output %q of node #%d (task #%d, edge #%d) was ignored: %s",
					v.Name, cand.Key, cand.NodeID, cand.TaskID, cand.EdgeID, reason))
				lastFailure[v.Name] = fmt.Sprintf("output %q of node #%d (task #%d)", cand.Key, cand.NodeID, cand.TaskID)
			}
		}
		if resolved {
			continue
		}

		if wfVar, ok := bindings[v.Name]; ok {
			if raw, exists := r.run.Environment[wfVar]; exists {
				val, err := coerceWorkflowInputValue(v, raw)
				if err == nil && !(v.Required && workflowValueIsEmpty(val)) {
					result[v.Name] = val
					res.lines = append(res.lines, fmt.Sprintf("Input %q from workflow variable %q", v.Name, wfVar))
					resolved = true
				} else {
					reason := "value does not fit the variable type"
					if err != nil {
						reason = err.Error()
					} else if workflowValueIsEmpty(val) {
						reason = "empty value"
					}
					res.lines = append(res.lines, fmt.Sprintf("Input %q: workflow variable %q was ignored: %s", v.Name, wfVar, reason))
					lastFailure[v.Name] = fmt.Sprintf("workflow variable %q", wfVar)
				}
			}
		}
		if resolved {
			continue
		}

		if raw, ok := static[v.Name]; ok {
			val, err := coerceWorkflowInputValue(v, raw)
			if err == nil && !(v.Required && workflowValueIsEmpty(val)) {
				result[v.Name] = val
				res.lines = append(res.lines, fmt.Sprintf("Input %q from node static value", v.Name))
				resolved = true
			} else {
				reason := "value does not fit the variable type"
				if err != nil {
					reason = err.Error()
				} else if workflowValueIsEmpty(val) {
					reason = "empty value"
				}
				res.lines = append(res.lines, fmt.Sprintf("Input %q: node static value was ignored: %s", v.Name, reason))
			}
		}
		if resolved {
			continue
		}

		if def, ok := workflowSurveyVarDefault(v); ok {
			val, err := coerceWorkflowInputValue(v, def)
			if err == nil && !(v.Required && workflowValueIsEmpty(val)) {
				result[v.Name] = val
				res.lines = append(res.lines, fmt.Sprintf("Input %q from default value", v.Name))
				resolved = true
			}
		}
		if resolved {
			continue
		}

		if v.Required {
			msg := fmt.Sprintf("Required variable %q has no value", v.Name)
			if detail, ok := lastFailure[v.Name]; ok {
				msg += " (" + detail + ")"
			} else if expected := expectedSources[v.Name]; len(expected) > 0 {
				msg += " (" + expected[0] + ")"
			}
			res.failures = append(res.failures, msg)
		}
	}

	if len(result) > 0 || len(tpl.SurveyVars) > 0 {
		b, err := json.Marshal(result)
		if err != nil {
			return res, err
		}
		res.environment = string(b)
	}
	return res, nil
}

func workflowValueIsEmpty(val any) bool {
	switch v := val.(type) {
	case nil:
		return true
	case string:
		return v == ""
	case []string:
		return len(v) == 0
	case []any:
		return len(v) == 0
	}
	return false
}

func workflowSurveyVarDefault(v db.SurveyVar) (any, bool) {
	if v.DefaultValue == nil || len(v.DefaultValue.Values) == 0 {
		return nil, false
	}
	if v.Type == db.SurveyVarSelect {
		values := make([]string, len(v.DefaultValue.Values))
		copy(values, v.DefaultValue.Values)
		return values, true
	}
	return v.DefaultValue.Values[0], true
}

func workflowScalarString(raw any) (string, bool) {
	switch v := raw.(type) {
	case string:
		return v, true
	case json.Number:
		return v.String(), true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", false
		}
		if v == math.Trunc(v) && math.Abs(v) < 1e18 {
			return strconv.FormatInt(int64(v), 10), true
		}
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case float32:
		return workflowScalarString(float64(v))
	case int:
		return strconv.Itoa(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case bool:
		return strconv.FormatBool(v), true
	default:
		return "", false
	}
}

func workflowValueAllowed(v db.SurveyVar, s string) bool {
	for _, ev := range v.Values {
		if ev.Value == s {
			return true
		}
	}
	return false
}

func workflowJSONNumberIntString(n json.Number) (string, bool) {
	raw := n.String()
	if workflowIntPattern.MatchString(raw) {
		return raw, true
	}
	f, err := n.Float64()
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return "", false
	}
	return strconv.FormatInt(int64(f), 10), true
}

// coerceWorkflowInputValue converts an output/workflow/static value into the
// shape a survey variable holds in task.Environment.
func coerceWorkflowInputValue(v db.SurveyVar, raw any) (any, error) {
	if raw == nil {
		return nil, fmt.Errorf("value is null")
	}
	switch v.Type {
	case db.SurveyVarSecret:
		return nil, fmt.Errorf("secret variables can not be mapped")
	case db.SurveyVarInt:
		switch n := raw.(type) {
		case string:
			if !workflowIntPattern.MatchString(n) {
				return nil, fmt.Errorf("value must be an integer")
			}
			return n, nil
		case json.Number:
			if s, ok := workflowJSONNumberIntString(n); ok {
				return s, nil
			}
			return nil, fmt.Errorf("value must be an integer")
		case float64:
			if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
				return nil, fmt.Errorf("value must be an integer")
			}
			return strconv.FormatInt(int64(n), 10), nil
		case int:
			return strconv.Itoa(n), nil
		case int64:
			return strconv.FormatInt(n, 10), nil
		default:
			return nil, fmt.Errorf("value must be an integer")
		}
	case db.SurveyVarEnum:
		s, ok := workflowScalarString(raw)
		if !ok {
			return nil, fmt.Errorf("value must be a scalar")
		}
		if !workflowValueAllowed(v, s) {
			return nil, fmt.Errorf("value is not in values list")
		}
		return s, nil
	case db.SurveyVarSelect:
		var items []any
		switch list := raw.(type) {
		case []any:
			items = list
		case []string:
			items = make([]any, len(list))
			for i := range list {
				items[i] = list[i]
			}
		default:
			items = []any{raw}
		}
		out := make([]string, 0, len(items))
		for _, item := range items {
			s, ok := workflowScalarString(item)
			if !ok {
				return nil, fmt.Errorf("value must be a list of scalars")
			}
			if !workflowValueAllowed(v, s) {
				return nil, fmt.Errorf("value is not in values list")
			}
			out = append(out, s)
		}
		return out, nil
	default: // string / text
		switch raw.(type) {
		case []any, []string, map[string]any:
			b, err := json.Marshal(raw)
			if err != nil {
				return nil, err
			}
			return string(b), nil
		}
		if s, ok := workflowScalarString(raw); ok {
			return s, nil
		}
		return nil, fmt.Errorf("value must be a string")
	}
}

func normalizeWorkflowSurveyAnswer(v db.SurveyVar, raw any) (any, error) {
	if raw == nil {
		return nil, nil
	}
	invalid := func(msg string) error {
		return common_errors.NewValidationError(fmt.Sprintf("survey variable %q: %s", v.Name, msg))
	}
	switch v.Type {
	case db.SurveyVarSecret:
		return nil, invalid("secret variables are not supported in workflow surveys")
	case db.SurveyVarInt:
		switch n := raw.(type) {
		case string:
			if !workflowIntPattern.MatchString(n) {
				return nil, invalid("value must be an integer")
			}
			return n, nil
		case json.Number:
			if s, ok := workflowJSONNumberIntString(n); ok {
				return s, nil
			}
			return nil, invalid("value must be an integer")
		case float64:
			if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
				return nil, invalid("value must be an integer")
			}
			return strconv.FormatInt(int64(n), 10), nil
		case int:
			return strconv.Itoa(n), nil
		case int64:
			return strconv.FormatInt(n, 10), nil
		default:
			return nil, invalid("value must be an integer")
		}
	case db.SurveyVarEnum:
		s, ok := raw.(string)
		if !ok || !workflowValueAllowed(v, s) {
			return nil, invalid("value is not in values list")
		}
		return s, nil
	case db.SurveyVarSelect:
		var items []any
		switch list := raw.(type) {
		case []any:
			items = list
		case []string:
			items = make([]any, len(list))
			for i := range list {
				items[i] = list[i]
			}
		default:
			items = []any{raw}
		}
		out := make([]string, 0, len(items))
		for _, item := range items {
			s, ok := item.(string)
			if !ok || !workflowValueAllowed(v, s) {
				return nil, invalid("value is not in values list")
			}
			out = append(out, s)
		}
		return out, nil
	default: // string / text
		switch raw.(type) {
		case []any, []string, map[string]any:
			return nil, invalid("value must be a string")
		}
		if _, ok := workflowScalarString(raw); !ok {
			return nil, invalid("value must be a string")
		}
		if s, ok := raw.(string); ok {
			return s, nil
		}
		return raw, nil
	}
}

// buildWorkflowRunEnvironment applies defaults, drops undeclared keys and
// validates the survey answers of a new run.
func buildWorkflowRunEnvironment(vars []db.SurveyVar, answers db.MapStringAnyField) (db.MapStringAnyField, error) {
	if len(vars) == 0 {
		return nil, nil
	}
	env := make(db.MapStringAnyField)
	for _, v := range vars {
		var value any
		hasValue := false

		if raw, ok := answers[v.Name]; ok && raw != nil {
			normalized, err := normalizeWorkflowSurveyAnswer(v, raw)
			if err != nil {
				return nil, err
			}
			if !workflowValueIsEmpty(normalized) {
				value = normalized
				hasValue = true
			}
		}
		if !hasValue {
			if def, ok := workflowSurveyVarDefault(v); ok {
				normalized, err := normalizeWorkflowSurveyAnswer(v, def)
				if err != nil {
					return nil, err
				}
				if !workflowValueIsEmpty(normalized) {
					value = normalized
					hasValue = true
				}
			}
		}
		if !hasValue {
			if v.Required {
				return nil, common_errors.NewValidationError(
					fmt.Sprintf("workflow survey variable %q is required", v.Name))
			}
			continue
		}
		env[v.Name] = value
	}
	if len(env) == 0 {
		return nil, nil
	}
	return env, nil
}
