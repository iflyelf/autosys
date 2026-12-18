package server

import (
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
)

// selfHostedPlan 是自托管版的授权标识。autosys 以自研方式实现了全部功能,
// 不再依赖外部授权服务器, 也不限制用户数、Runner 数与节点数。
const selfHostedPlan = "enterprise_selfhosted"

// selfHostedToken 返回当前实例的授权信息: 永远处于激活状态。
func selfHostedToken() pro_interfaces.SubscriptionToken {
	return pro_interfaces.SubscriptionToken{
		Company:   "autosys",
		State:     "active",
		Key:       "",
		Plan:      selfHostedPlan,
		Users:     0,
		ExpiresAt: time.Now().UTC().AddDate(100, 0, 0),
	}
}

type SubscriptionServiceImpl struct{}

// NewSubscriptionService 返回自托管授权服务, 不设任何数量限制。
func NewSubscriptionService(_ db.UserManager, _ db.OptionsManager, _ db.RunnerManager, _ db.TerraformStore) pro_interfaces.SubscriptionService {
	return &SubscriptionServiceImpl{}
}

func (s *SubscriptionServiceImpl) GetToken() (res pro_interfaces.SubscriptionToken, err error) {
	return selfHostedToken(), nil
}

func (s *SubscriptionServiceImpl) HasActiveSubscription() bool {
	return true
}

func (s *SubscriptionServiceImpl) CanAddProUser() (ok bool, err error) {
	return true, nil
}

// StartValidationCron 自托管授权不会过期, 无需定时校验。
func (s *SubscriptionServiceImpl) StartValidationCron() {}

func (s *SubscriptionServiceImpl) CanAddRole() (ok bool, err error) {
	return true, nil
}

func (s *SubscriptionServiceImpl) CanAddRunner() (ok bool, err error) {
	return true, nil
}

func (s *SubscriptionServiceImpl) CanAddTerraformHTTPBackend() (ok bool, err error) {
	return true, nil
}
