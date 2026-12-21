package worker

import (
	"context"
	"cube/store"
	"cube/task"
	"errors"
	"fmt"
	"log"
	"runtime"
	"time"

	"github.com/golang-collections/collections/queue"
)

type Worker struct {
	Name      string
	Queue     queue.Queue
	Db        store.Store
	TaskCount int
	Stats     *Stats
	MacStats  *MacStats
}

func New(name string, taskDbType string) *Worker {
	w := Worker{
		Name:  name,
		Queue: *queue.New(),
	}
	var s store.Store
	switch taskDbType {
	case "memory":
		s = store.NewInMemoryTaskStore()
	}
	w.Db = s
	return &w
}

func (w *Worker) InspectTask(t task.Task) task.DockerInspectResponse {
	config := task.NewConfig(&t)
	d := task.NewDocker(config)
	return d.Inspect(t.ContainerID)
}

func (w *Worker) AddTask(t task.Task) {
	w.Queue.Enqueue(t)
}

// TODO: can be more sophistctd via interface usage
func (w *Worker) CollectStats() {
	fmt.Println("I collected stats")
	for {
		log.Println("Collectings stats")

		switch runtime.GOOS {
		case "darwin":
			fmt.Println("macOS")
			w.MacStats = GetMacStats()
			w.MacStats.TaskCount = w.TaskCount
		case "linux":
			fmt.Println("Linux")
			w.Stats = GetStats()
			w.Stats.TaskCount = w.TaskCount
		default:
			fmt.Printf("Other OS: %s\n", runtime.GOOS)
		}

		time.Sleep(15 * time.Second)
	}
}

func (w *Worker) GetTasks() []*task.Task {
	taskList, err := w.Db.List()
	if err != nil {
		log.Printf("error getting list of tasks: %v\n", err)
		return nil
	}
	return taskList.([]*task.Task)
}

func (w *Worker) runTask() task.DockerResult {
	/// fmt.Println("I run task")
	t := w.Queue.Dequeue()
	if t == nil {
		log.Println("No tasks in queue")
		return task.DockerResult{
			Error: nil,
		}
	}

	taskQueued := t.(task.Task)

	persisted, err := w.Db.Get(taskQueued.ID.String())
	if err != nil {
		fmt.Printf("Error getting taskPersist %s\n", taskQueued.ID.String())
		return task.DockerResult{
			Error: err,
		}
	}

	var taskPersisted *task.Task

	if taskPersisted == nil {
		taskPersisted = &taskQueued
		err = w.Db.Put(taskQueued.ID.String(), &taskQueued)
		if err != nil {
			fmt.Printf("Error updating task %s in db, %v", taskQueued.ID.String(), err)
			return task.DockerResult{
				Error: err,
			}
		}
	} else {
		var ok bool
		taskPersisted, ok = persisted.(*task.Task)
		if !ok {
			return task.DockerResult{
				Error: fmt.Errorf("unexpected task type: %T", persisted),
			}
		}
	}

	var result task.DockerResult
	if task.ValidStateTransition(taskPersisted.State, taskQueued.State) {
		switch taskQueued.State {
		case task.Scheduled:
			result = w.StartTask(taskQueued)
		case task.Completed:
			result = w.StopTask(taskQueued)
		default:
			result.Error = errors.New("We should not be here")
		}
	} else {
		err := fmt.Errorf("Invalid state transition from %v to %v", taskPersisted.State, taskQueued.State)
		result.Error = err
	}
	return result
}

func (w *Worker) StartTask(t task.Task) task.DockerResult {
	// fmt.Println("I start task")
	t.StartTime = time.Now().UTC()
	config := task.NewConfig(&t)
	d := task.NewDocker(config)
	defer d.Client.Close()
	result := d.Run(context.Background())
	if result.Error != nil {
		log.Printf("Err running task %v: %v\n", t.ID, result.Error)
		t.State = task.Failed
		w.Db.Put(t.ID.String(), &t)
		return result
	}
	t.ContainerID = result.ContainerId
	t.State = task.Running
	w.Db.Put(t.ID.String(), &t)

	return result
}

func (w *Worker) StopTask(t task.Task) task.DockerResult {
	// fmt.Println("I stop task")
	config := task.NewConfig(&t)
	d := task.NewDocker(config)
	defer d.Client.Close()

	stopResult := d.Stop(context.Background(), t.ContainerID)
	if stopResult.Error != nil {
		log.Printf("Error stopping contianer %v: %v\n", t.ContainerID, stopResult.Error)
	}
	removeResult := d.Remove(context.Background(), t.ContainerID)
	if removeResult.Error != nil {
		log.Printf("Error removing contianer %v: %v\n", t.ContainerID, removeResult.Error)
	}

	t.FinishTime = time.Now().UTC()
	t.State = task.Completed
	w.Db.Put(t.ID.String(), &t)
	log.Printf("Stopped and removed container %v for task %v\n", t.ContainerID, t.ID)

	return removeResult
}

func (w *Worker) UpdateTasks() {
	tasks, err := w.Db.List()
	if err != nil {
		log.Printf("error getting list of tasks: %v\n", err)
		return
	}

	for id, t := range tasks.([]*task.Task) {
		if t.State == task.Running {
			resp := w.InspectTask(*t)
			if resp.Error != nil {
				fmt.Printf("ERROR: %v\n", resp.Error)
			}
			if resp.Container == nil {
				log.Printf("No container for running task %s\n", id)
				t.State = task.Failed
				w.Db.Put(t.ID.String(), t)
			}
			if resp.Container.State.Status == "exited" {
				log.Printf("Container for task %s in non-running state %s", id, resp.Container.State.Status)
				t.State = task.Failed
				w.Db.Put(t.ID.String(), t)
			}
			t.HostPorts = resp.Container.NetworkSettings.Ports
			w.Db.Put(t.ID.String(), t)
		}
	}
}

func (w *Worker) RunTasks() {
	for {
		if w.Queue.Len() != 0 {
			result := w.runTask()
			if result.Error != nil {
				log.Printf("Error running task: %v\n", result.Error)
			}
		} else {
			log.Printf("No tasks to processed currently.\n")
		}
		log.Println("Sleeping for 10 secs")
		time.Sleep(10 * time.Second)
	}
}
