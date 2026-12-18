package stage_parsers

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
)

// ansibleParserState 是在任务日志行之间保持的解析状态 (保存在 TaskRunner.currentState)。
type ansibleParserState struct {
	// currentTask 是最近一个 TASK / RUNNING HANDLER 头里的任务名
	currentTask string
	// recap 表示当前处于 PLAY RECAP 段落
	recap bool
	// errorHost 非空时正在收集一个多行失败块 (YAML 格式的结果)
	errorHost  string
	errorLines []string
}

var (
	ansiEscapeRE   = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)
	ansiOSC_RE     = regexp.MustCompile(`\x1b\][^\x07]*\x07`)
	taskHeaderRE   = regexp.MustCompile(`^(?:TASK|RUNNING HANDLER) \[(.*)\]\s`)
	recapHostRE    = regexp.MustCompile(`^(\S+)\s*:\s*ok=(\d+)\s+changed=(\d+)\s+unreachable=(\d+)\s+failed=(\d+)\s+skipped=(\d+)\s+rescued=(\d+)\s+ignored=(\d+)`)
	ansibleFatalRE = regexp.MustCompile(`^(?:fatal|failed):\s*\[([^\]]+)\](.*?)=>\s*(.*)$`)
)

// MoveToNextStage 在任务日志逐行写入时被调用, 解析 Ansible 输出并生成任务摘要数据:
//   - PLAY RECAP 中每台主机的 ok/changed/failed/... 统计 -> task__ansible_host
//   - fatal / failed 的失败任务 -> task__ansible_error (支持单行 JSON 与多行 YAML 结果)
//
// 其它应用 (Terraform 等) 目前不产生阶段数据, 直接透传当前状态。
func MoveToNextStage(
	_ db.Store,
	ansibleTaskRepo db.AnsibleTaskRepository,
	_ pro_interfaces.LogWriteService,
	app db.TemplateApp,
	projectID int,
	currentState any,
	currentStage *db.TaskStage,
	_ *db.TaskOutput,
	newOutput db.TaskOutput,
) (newStage *db.TaskStage, newState any, err error) {
	newStage = currentStage
	if app != db.AppAnsible || ansibleTaskRepo == nil {
		return newStage, currentState, nil
	}

	state, ok := currentState.(*ansibleParserState)
	if !ok || state == nil {
		state = &ansibleParserState{}
	}
	newState = state

	line := stripAnsi(newOutput.Output)
	line = strings.TrimRight(line, "\r\n")

	// 多行失败块: 以缩进行延续
	if state.errorHost != "" {
		if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
			if trimmed := strings.TrimSpace(line); trimmed != "" {
				state.errorLines = append(state.errorLines, trimmed)
			}
			return newStage, newState, nil
		}
		if err = flushAnsibleError(ansibleTaskRepo, projectID, newOutput.TaskID, state); err != nil {
			return newStage, newState, err
		}
	}

	plain := strings.TrimSpace(line)
	if plain == "" {
		return newStage, newState, nil
	}

	if strings.HasPrefix(plain, "PLAY RECAP") {
		state.recap = true
		state.currentTask = ""
		return newStage, newState, nil
	}
	if strings.HasPrefix(plain, "PLAY [") {
		state.recap = false
		state.currentTask = ""
		return newStage, newState, nil
	}
	if m := taskHeaderRE.FindStringSubmatch(plain); m != nil {
		state.recap = false
		state.currentTask = strings.TrimSpace(m[1])
		return newStage, newState, nil
	}

	if state.recap {
		if m := recapHostRE.FindStringSubmatch(plain); m != nil {
			host := db.AnsibleTaskHost{
				TaskID:      newOutput.TaskID,
				ProjectID:   projectID,
				Host:        m[1],
				Ok:          atoiSafe(m[2]),
				Changed:     atoiSafe(m[3]),
				Unreachable: atoiSafe(m[4]),
				Failed:      atoiSafe(m[5]),
				Skipped:     atoiSafe(m[6]),
				Rescued:     atoiSafe(m[7]),
				Ignored:     atoiSafe(m[8]),
				Created:     time.Now().UTC(),
			}
			if err = ansibleTaskRepo.CreateAnsibleTaskHost(host); err != nil {
				return newStage, newState, err
			}
			return newStage, newState, nil
		}
		state.recap = false
	}

	if m := ansibleFatalRE.FindStringSubmatch(plain); m != nil {
		host := strings.TrimSpace(m[1])
		rest := strings.TrimSpace(m[3])
		if rest == "" {
			// 结果在后续缩进行中 (YAML 格式)
			state.errorHost = host
			state.errorLines = nil
			return newStage, newState, nil
		}
		msg := extractAnsibleError(rest)
		if err = ansibleTaskRepo.CreateAnsibleTaskError(db.AnsibleTaskError{
			TaskID:    newOutput.TaskID,
			ProjectID: projectID,
			Host:      host,
			Task:      state.currentTask,
			Error:     msg,
			Created:   time.Now().UTC(),
		}); err != nil {
			return newStage, newState, err
		}
	}

	return newStage, newState, nil
}

func stripAnsi(s string) string {
	s = ansiEscapeRE.ReplaceAllString(s, "")
	return ansiOSC_RE.ReplaceAllString(s, "")
}

func atoiSafe(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}
	return n
}

// flushAnsibleError 把正在收集的多行失败块写入 task__ansible_error。
func flushAnsibleError(repo db.AnsibleTaskRepository, projectID int, taskID int, state *ansibleParserState) error {
	if state.errorHost == "" {
		return nil
	}
	msg := extractYAMLError(state.errorLines)
	host := state.errorHost
	task := state.currentTask
	state.errorHost = ""
	state.errorLines = nil
	return repo.CreateAnsibleTaskError(db.AnsibleTaskError{
		TaskID:    taskID,
		ProjectID: projectID,
		Host:      host,
		Task:      task,
		Error:     msg,
		Created:   time.Now().UTC(),
	})
}

// extractAnsibleError 从单行 JSON 结果 (或自由文本) 中取出错误信息。
func extractAnsibleError(rest string) string {
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, "{") {
		var result map[string]any
		if err := json.Unmarshal([]byte(rest), &result); err == nil {
			if msg := stringField(result, "msg"); msg != "" {
				return truncate(msg, 1000)
			}
			if stderr := stringField(result, "stderr"); stderr != "" {
				return truncate(stderr, 1000)
			}
			if stdout := stringField(result, "stdout"); stdout != "" {
				return truncate(stdout, 1000)
			}
			if compact, err := json.Marshal(result); err == nil {
				return truncate(string(compact), 1000)
			}
		}
	}
	return truncate(rest, 1000)
}

func stringField(m map[string]any, key string) string {
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

// extractYAMLError 从 YAML 缩进行中解析 msg (支持 msg: 文本 与 msg: | 多行块)。
func extractYAMLError(lines []string) string {
	for i, line := range lines {
		if !strings.HasPrefix(line, "msg:") {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(line, "msg:"))
		switch value {
		case "|", "|-", "|+", ">", ">-", ">+":
			var parts []string
			for _, next := range lines[i+1:] {
				parts = append(parts, next)
			}
			return truncate(strings.TrimSpace(strings.Join(parts, "\n")), 1000)
		case "":
			continue
		default:
			return truncate(unquoteYAML(value), 1000)
		}
	}
	if len(lines) == 0 {
		return "task failed"
	}
	return truncate(strings.Join(lines, "; "), 1000)
}

func unquoteYAML(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			if s[0] == '"' {
				if unquoted, err := strconv.Unquote(s); err == nil {
					return unquoted
				}
			}
			return s[1 : len(s)-1]
		}
	}
	return s
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max])
}
