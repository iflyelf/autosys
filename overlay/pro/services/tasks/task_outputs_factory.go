package tasks

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/semaphoreui/semaphore/pro_interfaces"
)

const (
	outputsFileName    = "outputs.json"
	outputsEnvVar      = "SEMAPHORE_OUTPUTS_FILE"
	callbackDirName    = "callback"
	callbackPluginFile = "semaphore_outputs.py"

	// maxOutputsBytes 是 outputs 文档的最大字节数 (1 MiB)
	maxOutputsBytes = 1 << 20
	// maxOutputsDepth 是 outputs 文档允许的最大嵌套深度
	maxOutputsDepth = 5
	maxOutputsKeys  = 200
	maxOutputKeyLen = 256
)

var outputsKeyRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.\-]{0,255}$`)

// NewTaskOutputsCollector 返回工作流任务输出收集器:
// 任务进程通过 SEMAPHORE_OUTPUTS_FILE 指向的文件提交 JSON 对象 (Ansible 由内置回调插件写入 set_stats 数据,
// Terraform/OpenTofu 取 terraform output -json 的 value), 收集器校验并规范化后交给任务记录保存。
func NewTaskOutputsCollector() pro_interfaces.TaskOutputsCollector {
	return &outputsCollector{}
}

type outputsCollector struct{}

func (c *outputsCollector) Begin(dir string, taskID int) (pro_interfaces.TaskOutputsCapture, error) {
	taskDir := filepath.Join(dir, fmt.Sprintf("task_%d_outputs", taskID))
	if err := os.MkdirAll(taskDir, 0o755); err != nil {
		return nil, err
	}
	file := filepath.Join(taskDir, outputsFileName)
	if err := os.WriteFile(file, []byte("{}"), 0o600); err != nil {
		return nil, err
	}
	return &outputsCapture{dir: taskDir, file: file}, nil
}

// Validate 校验远端 runner 上报的 outputs 文档, 并返回规范化后的紧凑 JSON。
func (c *outputsCollector) Validate(document string) (*string, error) {
	trimmed := strings.TrimSpace(document)
	if trimmed == "" || trimmed == "null" || trimmed == "{}" {
		return nil, nil
	}
	if len(trimmed) > maxOutputsBytes {
		return nil, fmt.Errorf("task outputs exceed %d bytes", maxOutputsBytes)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
		return nil, fmt.Errorf("task outputs must be a JSON object: %w", err)
	}
	if err := validateOutputs(doc); err != nil {
		return nil, err
	}
	return normalizeOutputs(doc)
}

type outputsCapture struct {
	dir         string
	file        string
	callbackDir string
}

func (c *outputsCapture) Env() []string {
	return []string{outputsEnvVar + "=" + c.file}
}

func (c *outputsCapture) AnsibleCallbackDir() (string, error) {
	if c.callbackDir != "" {
		return c.callbackDir, nil
	}
	dir := filepath.Join(c.dir, callbackDirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, callbackPluginFile), []byte(ansibleOutputsCallbackPlugin), 0o644); err != nil {
		return "", err
	}
	c.callbackDir = dir
	return dir, nil
}

// Collect 读取任务写入的 outputs 文件并合并 Terraform 输出。
func (c *outputsCapture) Collect(terraformOutputs []byte) (document *string, notes []string, err error) {
	merged := map[string]any{}

	data, readErr := os.ReadFile(c.file)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return nil, notes, readErr
	}
	if readErr == nil {
		trimmed := strings.TrimSpace(string(data))
		if trimmed != "" && trimmed != "{}" && trimmed != "null" {
			if len(trimmed) > maxOutputsBytes {
				return nil, notes, fmt.Errorf("task outputs exceed %d bytes", maxOutputsBytes)
			}
			var doc map[string]any
			if err = json.Unmarshal(data, &doc); err != nil {
				return nil, notes, fmt.Errorf("outputs file is not a valid JSON object: %w", err)
			}
			if err = validateOutputs(doc); err != nil {
				return nil, notes, err
			}
			for k, v := range doc {
				merged[k] = v
			}
		}
	}

	if len(terraformOutputs) > 0 {
		var tf map[string]struct {
			Value any `json:"value"`
		}
		if err = json.Unmarshal(terraformOutputs, &tf); err != nil {
			notes = append(notes, "Terraform outputs are not valid JSON and were skipped")
		} else {
			for k, v := range tf {
				if _, exists := merged[k]; exists {
					continue
				}
				if !outputsKeyRE.MatchString(k) {
					notes = append(notes, fmt.Sprintf("Terraform output %q was skipped: invalid name", k))
					continue
				}
				merged[k] = v.Value
			}
		}
	}

	if len(merged) == 0 {
		return nil, notes, nil
	}
	normalized, err := normalizeOutputs(merged)
	if err != nil {
		return nil, notes, err
	}
	return normalized, notes, nil
}

func (c *outputsCapture) Close() {
	if c.dir != "" {
		_ = os.RemoveAll(c.dir)
	}
}

func validateOutputs(doc map[string]any) error {
	if len(doc) > maxOutputsKeys {
		return fmt.Errorf("task outputs have more than %d keys", maxOutputsKeys)
	}
	for key, value := range doc {
		if !outputsKeyRE.MatchString(key) {
			return fmt.Errorf("invalid output name %q", key)
		}
		if err := validateValue(value, 0); err != nil {
			return fmt.Errorf("output %q: %w", key, err)
		}
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if len(encoded) > maxOutputsBytes {
		return fmt.Errorf("task outputs exceed %d bytes", maxOutputsBytes)
	}
	return nil
}

func validateValue(value any, depth int) error {
	if depth > maxOutputsDepth {
		return errors.New("value is nested too deeply")
	}
	switch v := value.(type) {
	case nil, bool, string, float64, int, int64, json.Number:
		return nil
	case []any:
		for _, item := range v {
			if err := validateValue(item, depth+1); err != nil {
				return err
			}
		}
		return nil
	case map[string]any:
		for k, item := range v {
			if strings.ContainsAny(k, "\x00\r\n") {
				return errors.New("invalid key in nested value")
			}
			if err := validateValue(item, depth+1); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported value type %T", value)
	}
}

func normalizeOutputs(doc map[string]any) (*string, error) {
	encoded, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	s := string(encoded)
	return &s, nil
}

// ansibleOutputsCallbackPlugin 是随任务下发的 Ansible 回调插件:
// 把 set_stats 写入的数据汇总到 SEMAPHORE_OUTPUTS_FILE 指向的文件。
const ansibleOutputsCallbackPlugin = `from __future__ import (absolute_import, division, print_function)
__metaclass__ = type

DOCUMENTATION = '''
    name: semaphore_outputs
    type: aggregate
    short_description: writes set_stats data to the task outputs file
    description:
      - Collects data passed to C(set_stats) and writes it as a JSON object to
        the file named by the C(SEMAPHORE_OUTPUTS_FILE) environment variable.
'''

import json
import os

from ansible.plugins.callback import CallbackBase


class CallbackModule(CallbackBase):
    CALLBACK_VERSION = 2.0
    CALLBACK_TYPE = 'aggregate'
    CALLBACK_NAME = 'semaphore_outputs'
    CALLBACK_NEEDS_ENABLED = False

    def __init__(self, *args, **kwargs):
        super(CallbackModule, self).__init__(*args, **kwargs)
        self._outputs = {}

    def _store(self, result):
        stats = result._result.get('ansible_stats') or {}
        data = stats.get('data') or {}
        if not isinstance(data, dict) or not data:
            return
        for key, value in data.items():
            self._outputs[key] = value
        self._flush()

    def _flush(self):
        path = os.environ.get('SEMAPHORE_OUTPUTS_FILE')
        if not path:
            return
        try:
            tmp = path + '.tmp'
            with open(tmp, 'w') as handle:
                json.dump(self._outputs, handle)
            os.replace(tmp, path)
        except (IOError, OSError):
            pass

    def v2_runner_on_ok(self, result):
        self._store(result)

    def v2_playbook_on_stats(self, stats):
        self._flush()
`
