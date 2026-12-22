package worker

import (
	"cube/task"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type ErrResponse struct {
	HTTPStatusCode int
	Message        string
}

type Api struct {
	Address string
	Port    int
	Worker  *Worker
	Router  *chi.Mux
}

func (api *Api) StartTaskHandler(w http.ResponseWriter, r *http.Request) {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	te := task.TaskEvent{}
	err := d.Decode(&te)
	if err != nil {
		msg := fmt.Sprintf("Error unmarshaling body: %v\n", err)
		log.Printf(msg)
		w.WriteHeader(400)
		e := ErrResponse{
			HTTPStatusCode: 400,
			Message:        msg,
		}
		json.NewEncoder(w).Encode(e)
		return
	}

	api.Worker.AddTask(te.Task)
	log.Printf("Added task %v\n", te.Task.ID)
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(te.Task)
}

func (api *Api) GetTasksHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(200)
	json.NewEncoder(w).Encode(api.Worker.GetTasks())
}

func (api *Api) StopTaskHandler(w http.ResponseWriter, r *http.Request) {
	taskID := chi.URLParam(r, "taskID")
	if taskID == "" {
		log.Printf("No taskID passed in request\n")
		w.WriteHeader(400)
	}

	tID, _ := uuid.Parse(taskID)
	taskToStop, err := api.Worker.Db.Get(tID.String())
	if err != nil {
		log.Printf("No task with ID %v\n", tID)
		w.WriteHeader(404)
	}

	taskTcopy := taskToStop.(*task.Task)
	taskCopy := *taskTcopy
	taskCopy.State = task.Completed
	api.Worker.AddTask(taskCopy)

	log.Printf("Added task %v to stop container %v\n", taskTcopy.ID, taskTcopy.ContainerID)
	w.WriteHeader(204)
}

func (api *Api) GetStatsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-type", "application/json")
	w.WriteHeader(200)
	json.NewEncoder(w).Encode(api.Worker.MacStats)
}

func (api *Api) initRouter() {
	api.Router = chi.NewRouter()
	api.Router.Route("/tasks", func(r chi.Router) {
		r.Post("/", api.StartTaskHandler)
		r.Get("/", api.GetTasksHandler)
		r.Route("/{taskID}", func(r chi.Router) {
			r.Delete("/", api.StopTaskHandler)
		})
	})
	api.Router.Route("/stats", func(r chi.Router) {
		r.Get("/", api.GetStatsHandler)
	})
}

func (api *Api) Start() {
	api.initRouter()
	http.ListenAndServe(fmt.Sprintf("%s:%d", api.Address, api.Port), api.Router)
}
