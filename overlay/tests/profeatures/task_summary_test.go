package profeatures

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	prosql "github.com/semaphoreui/semaphore/pro/db/sql"
	stageparsers "github.com/semaphoreui/semaphore/pro/pkg/stage_parsers"
	protasks "github.com/semaphoreui/semaphore/pro/services/tasks"
)

func TestTaskOutputsCollector(t *testing.T) {
	collector := protasks.NewTaskOutputsCollector()
	dir := t.TempDir()

	capture, err := collector.Begin(dir, 42)
	mustNoError(t, err)

	env := capture.Env()
	if len(env) != 1 || !strings.HasPrefix(env[0], "SEMAPHORE_OUTPUTS_FILE=") {
		t.Fatalf("unexpected env: %v", env)
	}
	outputsFile := strings.TrimPrefix(env[0], "SEMAPHORE_OUTPUTS_FILE=")
	if !strings.Contains(outputsFile, "task_42_outputs") {
		t.Fatalf("outputs file should live in per-task dir: %s", outputsFile)
	}

	// Ansible 回调插件随任务下发
	cbDir, err := capture.AnsibleCallbackDir()
	mustNoError(t, err)
	pluginPath := filepath.Join(cbDir, "semaphore_outputs.py")
	plugin, err := os.ReadFile(pluginPath)
	mustNoError(t, err)
	if !strings.Contains(string(plugin), "CALLBACK_NAME = 'semaphore_outputs'") ||
		!strings.Contains(string(plugin), "SEMAPHORE_OUTPUTS_FILE") {
		t.Fatalf("unexpected callback plugin content")
	}
	cbDir2, err := capture.AnsibleCallbackDir()
	mustNoError(t, err)
	if cbDir2 != cbDir {
		t.Fatalf("callback dir must be stable: %s != %s", cbDir2, cbDir)
	}

	// 空 outputs 返回 nil
	doc, notes, err := capture.Collect(nil)
	mustNoError(t, err)
	if doc != nil || len(notes) != 0 {
		t.Fatalf("empty outputs should give nil doc, got %v notes=%v", doc, notes)
	}

	// 任务写入的 outputs 文件 + Terraform 输出合并
	mustNoError(t, os.WriteFile(outputsFile, []byte(`{"build":"42","host":"web-01"}`), 0o600))
	tfOutputs := []byte(`{"ip":{"value":"10.0.0.1","sensitive":false},"build":{"value":"ignored"}}`)
	doc, notes, err = capture.Collect(tfOutputs)
	mustNoError(t, err)
	if doc == nil {
		t.Fatal("expected merged document")
	}
	var merged map[string]any
	mustNoError(t, json.Unmarshal([]byte(*doc), &merged))
	if merged["build"] != "42" || merged["host"] != "web-01" || merged["ip"] != "10.0.0.1" {
		t.Fatalf("unexpected merged outputs: %v", merged)
	}

	// 非法 JSON 文件导致 Collect 失败
	mustNoError(t, os.WriteFile(outputsFile, []byte(`not-json`), 0o600))
	if _, _, err = capture.Collect(nil); err == nil {
		t.Fatal("invalid outputs file must fail Collect")
	}

	// 校验远端上报的文档
	if out, err := collector.Validate(""); err != nil || out != nil {
		t.Fatalf("empty document should validate to nil: %v %v", out, err)
	}
	if out, err := collector.Validate("{}"); err != nil || out != nil {
		t.Fatalf("empty object should validate to nil: %v %v", out, err)
	}
	if _, err := collector.Validate(`{"bad key": 1}`); err == nil {
		t.Fatal("invalid key must be rejected")
	}
	if _, err := collector.Validate(`["not","object"]`); err == nil {
		t.Fatal("non-object document must be rejected")
	}
	out, err := collector.Validate(`{ "b": 2, "a": 1 }`)
	mustNoError(t, err)
	if out == nil || *out != `{"a":1,"b":2}` {
		t.Fatalf("unexpected normalized document: %v", out)
	}

	// Close 清理任务输出目录
	capture.Close()
	if _, err = os.Stat(outputsFile); !os.IsNotExist(err) {
		t.Fatalf("outputs file should be removed on Close, err=%v", err)
	}
}

func TestAnsibleStageParser_HostsAndErrors(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	project, err := core.CreateProject(db.Project{Name: "p"})
	mustNoError(t, err)
	_, err = core.Sql().Exec("PRAGMA foreign_keys = OFF")
	mustNoError(t, err)
	task, err := core.CreateTask(db.Task{TemplateID: 0, ProjectID: project.ID, Status: "running", Playbook: ""}, 0)
	mustNoError(t, err)
	_, err = core.Sql().Exec("PRAGMA foreign_keys = ON")
	mustNoError(t, err)

	repo := prosql.NewAnsibleTask(core)

	var state any
	var currentStage *db.TaskStage
	feed := func(line string) {
		newStage, newState, err := stageparsers.MoveToNextStage(
			core, repo, nil, db.AppAnsible, project.ID, state, currentStage, nil,
			db.TaskOutput{TaskID: task.ID, Output: line},
		)
		mustNoError(t, err)
		state, currentStage = newState, newStage
	}

	lines := []string{
		"TASK [Install nginx] **********************************************************\n",
		"fatal: [10.0.0.2]: FAILED! => {\"changed\": false, \"msg\": \"nginx install failed\"}\n",
		"TASK [Configure app] ***********************************************************\n",
		"fatal: [10.0.0.3]: FAILED! =>\n",
		"    changed: false\n",
		"    msg: |\n",
		"      line one\n",
		"      line two\n",
		"\x1b[0;31mfatal: [10.0.0.4]: UNREACHABLE! => {\"changed\": false, \"msg\": \"ssh unreachable\"}\x1b[0m\n",
		"PLAY RECAP *********************************************************************\n",
		"10.0.0.2                  : ok=2    changed=1    unreachable=0    failed=1    skipped=0    rescued=0    ignored=0   \n",
		"10.0.0.3                  : ok=1    changed=0    unreachable=0    failed=1    skipped=0    rescued=0    ignored=0   \n",
		"10.0.0.4                  : ok=0    changed=0    unreachable=1    failed=0    skipped=0    rescued=0    ignored=0   \n",
	}
	for _, line := range lines {
		feed(line)
	}

	hosts, err := repo.GetAnsibleTaskHosts(project.ID, task.ID)
	mustNoError(t, err)
	if len(hosts) != 3 {
		t.Fatalf("want 3 hosts, got %d: %+v", len(hosts), hosts)
	}
	byHost := map[string]db.AnsibleTaskHost{}
	for _, h := range hosts {
		byHost[h.Host] = h
	}
	if h := byHost["10.0.0.2"]; h.Ok != 2 || h.Changed != 1 || h.Failed != 1 {
		t.Fatalf("unexpected host stats: %+v", h)
	}
	if h := byHost["10.0.0.4"]; h.Unreachable != 1 || h.Failed != 0 {
		t.Fatalf("unexpected unreachable host stats: %+v", h)
	}

	errs, err := repo.GetAnsibleTaskErrors(project.ID, task.ID)
	mustNoError(t, err)
	if len(errs) != 3 {
		t.Fatalf("want 3 errors, got %d: %+v", len(errs), errs)
	}
	if errs[0].Host != "10.0.0.2" || errs[0].Task != "Install nginx" || errs[0].Error != "nginx install failed" {
		t.Fatalf("unexpected first error: %+v", errs[0])
	}
	if errs[1].Host != "10.0.0.3" || errs[1].Task != "Configure app" || errs[1].Error != "line one\nline two" {
		t.Fatalf("unexpected yaml error: %+v", errs[1])
	}
	if errs[2].Host != "10.0.0.4" || errs[2].Error != "ssh unreachable" {
		t.Fatalf("unexpected ansi/unreachable error: %+v", errs[2])
	}

	// 非 Ansible 应用不产生数据
	_, _, err = stageparsers.MoveToNextStage(core, repo, nil, db.AppTerraform, project.ID, nil, nil, nil, db.TaskOutput{TaskID: task.ID, Output: "PLAY RECAP"})
	mustNoError(t, err)
}
