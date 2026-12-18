package server

import (
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const workflowReconcileInterval = 5 * time.Second

type workflowReconciler struct {
	repo db.WorkflowManager
	svc  pro_interfaces.WorkflowService

	mu      sync.Mutex
	stop    chan struct{}
	done    chan struct{}
	running bool
}

// NewWorkflowReconciler periodically progresses every active workflow run so
// approval timeouts and delay expiries fire without a task completion event
// and runs converge after a crash or restart.
func NewWorkflowReconciler(repo db.WorkflowManager, svc pro_interfaces.WorkflowService) pro_interfaces.WorkflowReconciler {
	if repo == nil || svc == nil {
		return nil
	}
	return &workflowReconciler{repo: repo, svc: svc}
}

func (r *workflowReconciler) Start() {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return
	}
	r.stop = make(chan struct{})
	r.done = make(chan struct{})
	r.running = true
	stop := r.stop
	done := r.done
	r.mu.Unlock()

	go func() {
		defer close(done)
		r.reconcile()
		ticker := time.NewTicker(workflowReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				r.reconcile()
			}
		}
	}()
}

func (r *workflowReconciler) Stop() {
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return
	}
	stop := r.stop
	done := r.done
	r.running = false
	close(stop)
	r.mu.Unlock()
	<-done
}

func (r *workflowReconciler) reconcile() {
	runs, err := r.repo.GetActiveWorkflowRuns()
	if err != nil {
		log.WithError(err).WithField("context", "workflow_reconciler").Warn("failed to list active workflow runs")
		return
	}
	for _, run := range runs {
		if err := r.svc.ProgressWorkflowRun(run.ProjectID, run.ID, nil); err != nil {
			log.WithError(err).WithFields(log.Fields{
				"context": "workflow_reconciler",
				"run_id":  run.ID,
			}).Warn("failed to reconcile workflow run")
		}
	}
}
