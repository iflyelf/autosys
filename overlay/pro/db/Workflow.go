package db

import (
	"errors"
	"fmt"
	"strings"

	coreDB "github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
)

// WorkflowConditionMatches reports whether an edge with the given condition
// is taken after its source node ends with status. Only terminal task statuses
// can satisfy a condition; success satisfies on_success/always, failure and
// stopped satisfy on_failure/always.
func WorkflowConditionMatches(status task_logger.TaskStatus, condition coreDB.WorkflowEdgeCondition) bool {
	switch condition {
	case coreDB.WorkflowEdgeOnSuccess:
		return status == task_logger.TaskSuccessStatus
	case coreDB.WorkflowEdgeOnFailure:
		return status == task_logger.TaskFailStatus || status == task_logger.TaskStoppedStatus
	case coreDB.WorkflowEdgeAlways:
		return status == task_logger.TaskSuccessStatus ||
			status == task_logger.TaskFailStatus ||
			status == task_logger.TaskStoppedStatus
	default:
		return false
	}
}

func workflowValidationError(format string, args ...any) error {
	return common_errors.NewValidationError(fmt.Sprintf(format, args...))
}

// ValidateWorkflowTemplate checks the workflow graph and survey before it is
// saved or started. It mirrors the editor's client-side checks and adds the
// server-only rules (DAG, edge input mappings, template survey bindings).
func ValidateWorkflowTemplate(d coreDB.WorkflowTemplateValidationStore, workflow coreDB.WorkflowTemplate) error {
	if strings.TrimSpace(workflow.Name) == "" {
		return workflowValidationError("workflow name can not be empty")
	}

	if err := coreDB.ValidateWorkflowSurveyVars(workflow.SurveyVars); err != nil {
		return err
	}

	if len(workflow.Nodes) == 0 {
		return workflowValidationError("workflow must have at least one node")
	}

	nodesByID := make(map[int]coreDB.WorkflowNode, len(workflow.Nodes))
	nodeKinds := make(map[int]coreDB.WorkflowNodeKind, len(workflow.Nodes))
	for _, node := range workflow.Nodes {
		if _, exists := nodesByID[node.ID]; exists {
			return workflowValidationError("workflow node id %d is used more than once", node.ID)
		}
		kind := node.EffectiveKind()
		if err := kind.Validate(); err != nil {
			return workflowValidationError("workflow node %d: %s", node.ID, err.Error())
		}
		if err := node.EffectiveConvergenceMode().Validate(); err != nil {
			return workflowValidationError("workflow node %d: %s", node.ID, err.Error())
		}
		nodesByID[node.ID] = node
		nodeKinds[node.ID] = kind
	}

	workflowVars := make(map[string]coreDB.SurveyVar, len(workflow.SurveyVars))
	for _, v := range workflow.SurveyVars {
		workflowVars[v.Name] = v
	}

	// Destination templates are looked up once per node.
	templates := make(map[int]coreDB.Template)

	for _, node := range workflow.Nodes {
		kind := node.EffectiveKind()
		if kind == coreDB.WorkflowNodeNoteKind {
			continue
		}

		switch kind {
		case coreDB.WorkflowNodeTaskKind:
			if node.TemplateID <= 0 {
				return workflowValidationError("workflow node %d: task node requires a template", node.ID)
			}
			if d != nil {
				tpl, ok := templates[node.TemplateID]
				if !ok {
					var err error
					tpl, err = d.GetTemplate(workflow.ProjectID, node.TemplateID)
					if err != nil {
						if errors.Is(err, coreDB.ErrNotFound) {
							return workflowValidationError("workflow node %d: template %d does not exist", node.ID, node.TemplateID)
						}
						return err
					}
					templates[node.TemplateID] = tpl
				}
				if err := validateWorkflowNodeSurveyInputs(node, tpl, workflowVars); err != nil {
					return err
				}
			}
		case coreDB.WorkflowNodeApprovalKind:
			if len(node.SurveyInputs) > 0 {
				return workflowValidationError("workflow node %d: only a task node may carry survey inputs", node.ID)
			}
			if node.ApprovalTimeout != nil && *node.ApprovalTimeout <= 0 {
				return workflowValidationError("workflow node %d: approval timeout must be greater than zero", node.ID)
			}
		case coreDB.WorkflowNodeDelayKind:
			if len(node.SurveyInputs) > 0 {
				return workflowValidationError("workflow node %d: only a task node may carry survey inputs", node.ID)
			}
			if node.DelaySeconds == nil || *node.DelaySeconds <= 0 {
				return workflowValidationError("workflow node %d: delay duration must be greater than zero", node.ID)
			}
		}
	}

	// Validate edges and collect the explicit mappings per destination node.
	explicitByNode := make(map[int]map[string]int)
	activeEdges := make([]coreDB.WorkflowEdge, 0, len(workflow.Edges))

	for i, edge := range workflow.Edges {
		edgeLabel := edge.ID
		if edgeLabel == 0 {
			edgeLabel = i + 1
		}
		src, srcOK := nodesByID[edge.SourceNodeID]
		dst, dstOK := nodesByID[edge.DestinationNodeID]
		if !srcOK {
			return workflowValidationError("workflow edge %d: source node %d does not exist", edgeLabel, edge.SourceNodeID)
		}
		if !dstOK {
			return workflowValidationError("workflow edge %d: destination node %d does not exist", edgeLabel, edge.DestinationNodeID)
		}
		if edge.SourceNodeID == edge.DestinationNodeID {
			return workflowValidationError("workflow edge %d: source and destination node can not be the same", edgeLabel)
		}

		srcKind := src.EffectiveKind()
		dstKind := dst.EffectiveKind()
		if srcKind == coreDB.WorkflowNodeNoteKind || dstKind == coreDB.WorkflowNodeNoteKind {
			// Note nodes are annotations and not part of the run graph.
			continue
		}

		if err := edge.Condition.Validate(); err != nil {
			return workflowValidationError("workflow edge %d: %s", edgeLabel, err.Error())
		}

		mode := edge.EffectiveInputMode()
		if err := mode.Validate(); err != nil {
			return workflowValidationError("workflow edge %d: %s", edgeLabel, err.Error())
		}

		if dstKind != coreDB.WorkflowNodeTaskKind {
			if mode == coreDB.WorkflowEdgeInputExplicit || len(edge.InputMappings) > 0 {
				return workflowValidationError("workflow edge %d: input mappings are only allowed on an edge into a task node", edgeLabel)
			}
		} else {
			if mode == coreDB.WorkflowEdgeInputByName && len(edge.InputMappings) > 0 {
				return workflowValidationError("workflow edge %d: input mappings require explicit input mode", edgeLabel)
			}
			if mode == coreDB.WorkflowEdgeInputExplicit {
				var tpl coreDB.Template
				if d != nil {
					var ok bool
					tpl, ok = templates[dst.TemplateID]
					if !ok {
						var err error
						tpl, err = d.GetTemplate(workflow.ProjectID, dst.TemplateID)
						if err != nil {
							if errors.Is(err, coreDB.ErrNotFound) {
								return workflowValidationError("workflow node %d: template %d does not exist", dst.ID, dst.TemplateID)
							}
							return err
						}
						templates[dst.TemplateID] = tpl
					}
				}
				tplVars := make(map[string]coreDB.SurveyVar, len(tpl.SurveyVars))
				for _, v := range tpl.SurveyVars {
					tplVars[v.Name] = v
				}
				seenVars := make(map[string]struct{}, len(edge.InputMappings))
				for j, mapping := range edge.InputMappings {
					if strings.TrimSpace(mapping.Var) == "" {
						return workflowValidationError("workflow edge %d: mapping %d: variable can not be empty", edgeLabel, j+1)
					}
					if _, dup := seenVars[mapping.Var]; dup {
						return workflowValidationError("workflow edge %d: variable %q is mapped more than once", edgeLabel, mapping.Var)
					}
					seenVars[mapping.Var] = struct{}{}

					if d != nil {
						v, exists := tplVars[mapping.Var]
						if !exists {
							return workflowValidationError("workflow edge %d: variable %q is not a survey variable of the destination template", edgeLabel, mapping.Var)
						}
						if v.Type == coreDB.SurveyVarSecret {
							return workflowValidationError("workflow edge %d: variable %q is a secret and can not be mapped", edgeLabel, mapping.Var)
						}
					}
					if !coreDB.IsValidWorkflowOutputName(mapping.Key) {
						return workflowValidationError("workflow edge %d: output key %q is invalid", edgeLabel, mapping.Key)
					}

					if dst.EffectiveConvergenceMode() == coreDB.WorkflowConvergenceAll {
						if explicitByNode[dst.ID] == nil {
							explicitByNode[dst.ID] = make(map[string]int)
						}
						if other, exists := explicitByNode[dst.ID][mapping.Var]; exists {
							return workflowValidationError("workflow node %d: variable %q is fed by more than one explicit edge (%d and %d)", dst.ID, mapping.Var, other, edgeLabel)
						}
						explicitByNode[dst.ID][mapping.Var] = edgeLabel
					}
				}
			}
		}

		activeEdges = append(activeEdges, edge)
	}

	if err := validateWorkflowAcyclic(workflow.Nodes, activeEdges); err != nil {
		return err
	}

	rootCount := 0
	incoming := make(map[int]bool)
	for _, edge := range activeEdges {
		incoming[edge.DestinationNodeID] = true
	}
	for _, node := range workflow.Nodes {
		if node.EffectiveKind() == coreDB.WorkflowNodeNoteKind {
			continue
		}
		if !incoming[node.ID] {
			rootCount++
		}
	}
	if rootCount == 0 {
		return workflowValidationError("workflow must have exactly one starting node")
	}
	if rootCount > 1 {
		return workflowValidationError("workflow has %d starting nodes; it must have exactly one", rootCount)
	}

	return nil
}

func validateWorkflowNodeSurveyInputs(node coreDB.WorkflowNode, tpl coreDB.Template, workflowVars map[string]coreDB.SurveyVar) error {
	if len(node.SurveyInputs) == 0 {
		return nil
	}

	tplVars := make(map[string]coreDB.SurveyVar, len(tpl.SurveyVars))
	for _, v := range tpl.SurveyVars {
		tplVars[v.Name] = v
	}

	seen := make(map[string]struct{}, len(node.SurveyInputs))
	for _, input := range node.SurveyInputs {
		if strings.TrimSpace(input.Var) == "" {
			return workflowValidationError("workflow node %d: survey input variable can not be empty", node.ID)
		}
		if _, dup := seen[input.Var]; dup {
			return workflowValidationError("workflow node %d: survey variable %q is bound more than once", node.ID, input.Var)
		}
		seen[input.Var] = struct{}{}

		v, exists := tplVars[input.Var]
		if !exists {
			return workflowValidationError("workflow node %d: template has no survey variable %q", node.ID, input.Var)
		}
		if v.Type == coreDB.SurveyVarSecret {
			return workflowValidationError("workflow node %d: survey variable %q is a secret and can not be bound", node.ID, input.Var)
		}
		if _, exists := workflowVars[input.WorkflowVar]; !exists {
			return workflowValidationError("workflow node %d: workflow has no survey variable %q", node.ID, input.WorkflowVar)
		}
	}
	return nil
}

func validateWorkflowAcyclic(nodes []coreDB.WorkflowNode, edges []coreDB.WorkflowEdge) error {
	adjacency := make(map[int][]int)
	indegree := make(map[int]int)
	for _, node := range nodes {
		if node.EffectiveKind() == coreDB.WorkflowNodeNoteKind {
			continue
		}
		indegree[node.ID] = 0
	}
	for _, edge := range edges {
		if _, ok := indegree[edge.SourceNodeID]; !ok {
			continue
		}
		if _, ok := indegree[edge.DestinationNodeID]; !ok {
			continue
		}
		adjacency[edge.SourceNodeID] = append(adjacency[edge.SourceNodeID], edge.DestinationNodeID)
		indegree[edge.DestinationNodeID]++
	}

	queue := make([]int, 0, len(indegree))
	for id, deg := range indegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}
	visited := 0
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		visited++
		for _, next := range adjacency[id] {
			indegree[next]--
			if indegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if visited != len(indegree) {
		return workflowValidationError("workflow contains a cycle")
	}
	return nil
}

// WorkflowRootNode returns the single starting node of the graph. Note nodes
// are annotations and do not participate in root detection.
func WorkflowRootNode(workflow coreDB.WorkflowTemplate) (coreDB.WorkflowNode, error) {
	if len(workflow.Nodes) == 0 {
		return coreDB.WorkflowNode{}, workflowValidationError("workflow must have at least one node")
	}

	noteNodes := make(map[int]bool)
	for _, node := range workflow.Nodes {
		if node.EffectiveKind() == coreDB.WorkflowNodeNoteKind {
			noteNodes[node.ID] = true
		}
	}
	incoming := make(map[int]bool)
	for _, edge := range workflow.Edges {
		if noteNodes[edge.SourceNodeID] || noteNodes[edge.DestinationNodeID] {
			continue
		}
		incoming[edge.DestinationNodeID] = true
	}

	var roots []coreDB.WorkflowNode
	for _, node := range workflow.Nodes {
		if node.EffectiveKind() == coreDB.WorkflowNodeNoteKind {
			continue
		}
		if !incoming[node.ID] {
			roots = append(roots, node)
		}
	}
	switch len(roots) {
	case 0:
		return coreDB.WorkflowNode{}, workflowValidationError("workflow must have exactly one starting node")
	case 1:
		return roots[0], nil
	default:
		return coreDB.WorkflowNode{}, workflowValidationError("workflow has %d starting nodes; it must have exactly one", len(roots))
	}
}
