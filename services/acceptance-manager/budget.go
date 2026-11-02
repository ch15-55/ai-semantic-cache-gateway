package main

import "fmt"

// Called under the task mutex, before creating a task directory, reserving a
// resource or writing a trace. A budget never truncates or enlarges accepted input.
func (m *Manager) validateCreateBudget(q TaskRequest) *apiError {
	if q.Mode == "mock" && q.Concurrency > m.mockConcurrency() {
		return &apiError{Code: "concurrency_cap_exceeded", Message: fmt.Sprintf("Mock 并发必须不超过 %d，未自动降级", m.mockConcurrency()), Field: "concurrency"}
	}
	if q.MockDemo != nil && (q.MockDemo.MaxRequests < 1 || q.MockDemo.MaxRequests > m.c.MaxRequests) {
		return &apiError{Code: "request_budget_exceeded", Message: "Mock 演示请求预算超出安装上限", Field: "mock_demo.max_requests"}
	}
	if q.Concurrency > m.maxConcurrency() {
		return &apiError{Code: "concurrency_cap_exceeded", Message: fmt.Sprintf("请求并发 %d 超过服务器能力 %d，未派发且未自动降级", q.Concurrency, m.maxConcurrency()), Field: "concurrency"}
	}
	if len(q.Inputs) > m.c.MaxRequests {
		return &apiError{Code: "request_budget_exceeded", Message: fmt.Sprintf("输入 %d 条超过服务器请求预算 %d，整批未派发，请减少输入或由管理员调整预算", len(q.Inputs), m.c.MaxRequests), Field: "inputs", Line: m.c.MaxRequests + 1}
	}
	if q.Mode == "replay" && validID(q.ReplayID) {
		source := m.tasks[q.ReplayID]
		if source == nil || !terminalState(source.State) || source.Mode == "replay" {
			return nil
		}
		var plan struct {
			Planned int `json:"planned"`
		}
		if e := readJSONFile(m.taskPath(q.ReplayID, "plan.json"), &plan); e != nil || plan.Planned < 1 || plan.Planned > 100000 {
			return &apiError{Code: "replay_plan_unavailable", Message: "源任务计划缺失或无效，无法核对回放预算；源证据未改动", Field: "replay_id"}
		}
		if plan.Planned > m.c.MaxRequests {
			return &apiError{Code: "request_budget_exceeded", Message: fmt.Sprintf("回放源计划 %d 个请求超过当前服务器预算 %d；不截断回放且不修改源证据", plan.Planned, m.c.MaxRequests), Field: "replay_id"}
		}
	}
	return nil
}
