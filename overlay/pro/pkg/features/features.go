package features

import (
	"encoding/json"
	"errors"
	"os"
	"strings"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
)

// allFeatures 是 autosys 已自行实现的全部功能。
func allFeatures() pro_interfaces.Features {
	return pro_interfaces.Features{
		ProjectRunners:            true,
		TerraformBackend:          true,
		TaskSummary:               true,
		SecretStorages:            true,
		SecretStorageManagement:   true,
		SecretStorageManagementEx: true,
		CustomRolesManagement:     true,
		GlobalRolesManagement:     true,
		// HA (Redis) 由 overlay 自研实现 (pro/services/ha, pro/services/tasks)
		HighAvailability: true,
		// 工作流引擎与接口已由 overlay 自行实现
		Workflows:                      true,
		WorkflowIntegrationsManagement: true,
		// Docker / K8s 执行器已接入 ExecutorProvider
		DockerExecutor:  true,
		K8sExecutor:     true,
		AuditLogFilters: true,
	}
}

// applyFeatureSwitches 支持在部署层面按需关闭某个功能, 便于灰度或回退。
// 环境变量 AUTOSYS_FEATURES_DISABLED 为逗号分隔的 JSON 字段名, 例如:
//
//	AUTOSYS_FEATURES_DISABLED=workflows,docker_executor
func applyFeatureSwitches(f pro_interfaces.Features) pro_interfaces.Features {
	raw := strings.TrimSpace(os.Getenv("AUTOSYS_FEATURES_DISABLED"))
	if raw == "" {
		return f
	}
	data, err := json.Marshal(f)
	if err != nil {
		return f
	}
	values := map[string]any{}
	if err = json.Unmarshal(data, &values); err != nil {
		return f
	}
	for _, name := range strings.Split(raw, ",") {
		name = strings.TrimSpace(name)
		if _, ok := values[name]; ok {
			values[name] = false
		}
	}
	out, err := json.Marshal(values)
	if err != nil {
		return f
	}
	var res pro_interfaces.Features
	if err = json.Unmarshal(out, &res); err != nil {
		return f
	}
	return res
}

// GetFeatures 返回某个授权计划下该用户可用的功能。
// plan 为空表示没有激活的授权 (与上游语义一致, 此时不开放任何增强功能);
// 自托管授权计划下开放 autosys 已实现的全部功能, 并受 AUTOSYS_FEATURES_DISABLED 控制。
func GetFeatures(_ *db.User, plan string) pro_interfaces.Features {
	if plan == "" {
		return pro_interfaces.Features{}
	}
	return applyFeatureSwitches(allFeatures())
}

// Enabled 判断部署开关是否允许某个功能 (按 JSON 字段名, 例如 workflows)。
// 供拿不到授权服务的控制器使用。
func Enabled(name string) bool {
	data, err := json.Marshal(applyFeatureSwitches(allFeatures()))
	if err != nil {
		return false
	}
	values := map[string]bool{}
	if err = json.Unmarshal(data, &values); err != nil {
		return false
	}
	return values[name]
}

// CurrentPlan 是激活授权的计划名, 无授权或非激活状态返回空字符串。
func CurrentPlan(subscription pro_interfaces.SubscriptionService) (string, error) {
	token, err := subscription.GetToken()
	switch {
	case errors.Is(err, db.ErrNotFound):
		return "", nil
	case err != nil:
		return "", err
	case token.State != "active":
		return "", nil
	}
	return token.Plan, nil
}
