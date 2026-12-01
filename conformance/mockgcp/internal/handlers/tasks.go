package handlers

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type taskEntry struct {
	Name         string         `json:"name"`
	ScheduleTime string         `json:"scheduleTime,omitempty"`
	CreateTime   string         `json:"createTime"`
	HTTPRequest  map[string]any `json:"httpRequest,omitempty"`
}

type queueEntry struct {
	Name  string `json:"name"`
	State string `json:"state"`
}

// TasksHandler implements Cloud Tasks v2 queue and task CRUD.
type TasksHandler struct {
	Stats  *state.Stats
	mu     sync.RWMutex
	queues map[string]*queueEntry
	tasks  map[string]*taskEntry
	seq    atomic.Int64
}

// NewTasksHandler initializes a TasksHandler.
func NewTasksHandler(stats *state.Stats) *TasksHandler {
	return &TasksHandler{
		Stats:  stats,
		queues: make(map[string]*queueEntry),
		tasks:  make(map[string]*taskEntry),
	}
}

func (h *TasksHandler) Handle(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v2/")
	h.Stats.TaskCalls.Add(1)

	if strings.HasSuffix(path, "/queues") {
		switch r.Method {
		case http.MethodPost:
			var req struct {
				Name string `json:"name"`
			}
			if err := decodeJSONBody(r, &req); err != nil {
				writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
				return
			}
			qName := req.Name
			if qName == "" {
				qName = fmt.Sprintf("%s/queue-%d", path, h.seq.Add(1))
			}
			entry := &queueEntry{Name: qName, State: "RUNNING"}
			h.mu.Lock()
			h.queues[qName] = entry
			h.mu.Unlock()
			writeJSON(w, http.StatusOK, entry)
		case http.MethodGet:
			h.listQueues(w, path)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.HasSuffix(path, "/tasks") && strings.Contains(path, "/queues/") {
		queueName := strings.TrimSuffix(path, "/tasks")
		switch r.Method {
		case http.MethodPost:
			var req struct {
				Task struct {
					Name         string         `json:"name"`
					ScheduleTime string         `json:"scheduleTime"`
					HTTPRequest  map[string]any `json:"httpRequest"`
				} `json:"task"`
			}
			if err := decodeJSONBody(r, &req); err != nil {
				writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
				return
			}
			tName := req.Task.Name
			if tName == "" {
				tName = fmt.Sprintf("%s/tasks/task-%d", queueName, h.seq.Add(1))
			}
			t := &taskEntry{
				Name:         tName,
				ScheduleTime: req.Task.ScheduleTime,
				CreateTime:   time.Now().UTC().Format(time.RFC3339Nano),
				HTTPRequest:  req.Task.HTTPRequest,
			}
			h.mu.Lock()
			if _, ok := h.queues[queueName]; !ok {
				h.queues[queueName] = &queueEntry{Name: queueName, State: "RUNNING"}
			}
			h.tasks[tName] = t
			h.mu.Unlock()
			writeJSON(w, http.StatusOK, t)
		case http.MethodGet:
			h.listTasks(w, path)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.Contains(path, "/tasks/") {
		switch r.Method {
		case http.MethodGet:
			h.getTask(w, path)
		case http.MethodDelete:
			h.mu.Lock()
			_, ok := h.tasks[path]
			delete(h.tasks, path)
			h.mu.Unlock()
			if !ok {
				writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "task not found")
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{})
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.Contains(path, "/queues/") {
		switch r.Method {
		case http.MethodGet:
			h.getQueue(w, path)
		case http.MethodDelete:
			h.mu.Lock()
			delete(h.queues, path)
			h.mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{})
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Cloud Tasks path: "+r.URL.Path)
}

func (h *TasksHandler) listQueues(w http.ResponseWriter, path string) {
	prefix := path + "/"
	h.mu.RLock()
	defer h.mu.RUnlock()
	var list []*queueEntry
	for k, q := range h.queues {
		if strings.HasPrefix(k, prefix) {
			list = append(list, q)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": list})
}

func (h *TasksHandler) listTasks(w http.ResponseWriter, path string) {
	prefix := path + "/"
	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k := range h.tasks {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	list := make([]*taskEntry, 0, len(keys))
	for _, k := range keys {
		list = append(list, h.tasks[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": list})
}

func (h *TasksHandler) getTask(w http.ResponseWriter, path string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	t, ok := h.tasks[path]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "task not found")
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *TasksHandler) getQueue(w http.ResponseWriter, path string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	q, ok := h.queues[path]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "queue not found")
		return
	}
	writeJSON(w, http.StatusOK, q)
}
