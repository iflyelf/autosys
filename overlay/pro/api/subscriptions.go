package api

import (
	"net/http"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/pro/services/server"
)

// subscriptionControllerImpl 提供自托管授权信息。autosys 已自行实现全部功能,
// 授权不来自外部服务器: 读取、激活、刷新都返回本地的长期授权, 重置也保持激活。
type subscriptionControllerImpl struct {
	service pro_interfaces.SubscriptionService
}

func NewSubscriptionController(
	optionsRepo db.OptionsManager,
	userRepo db.UserManager,
	runnerRepo db.RunnerManager,
	tfRepo db.TerraformStore,
) pro_interfaces.SubscriptionController {
	return &subscriptionControllerImpl{
		service: server.NewSubscriptionService(userRepo, optionsRepo, runnerRepo, tfRepo),
	}
}

func (ctrl *subscriptionControllerImpl) writeToken(w http.ResponseWriter) {
	token, err := ctrl.service.GetToken()
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, token)
}

func (ctrl *subscriptionControllerImpl) Delete(w http.ResponseWriter, r *http.Request) {
	ctrl.writeToken(w)
}

func (ctrl *subscriptionControllerImpl) Activate(w http.ResponseWriter, r *http.Request) {
	ctrl.writeToken(w)
}

func (ctrl *subscriptionControllerImpl) GetSubscription(w http.ResponseWriter, r *http.Request) {
	ctrl.writeToken(w)
}

func (ctrl *subscriptionControllerImpl) Refresh(w http.ResponseWriter, r *http.Request) {
	ctrl.writeToken(w)
}
