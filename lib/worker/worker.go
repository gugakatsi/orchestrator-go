package worker

import (
	"context"
	"cube/task"
	"errors"
	"fmt"
	"log"
	"runtime"
	"time"

	"github.com/golang-collections/collections/queue"
	"github.com/google/uuid"
)

type Worker struct {
	Name      string
	Queue     queue.Queue
	Db        map[uuid.UUID]*task.Task
	TaskCount int
	Stats     *Stats
	MacStats  *MacStats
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
	tasks := []*task.Task{}
	for _, t := range w.Db {
		tasks = append(tasks, t)
	}
	return tasks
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

	taskPersisted := w.Db[taskQueued.ID]
	if taskPersisted == nil {
		taskPersisted = &taskQueued
		w.Db[taskQueued.ID] = &taskQueued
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
		w.Db[t.ID] = &t
		return result
	}
	t.ContainerID = result.ContainerId
	t.State = task.Running
	w.Db[t.ID] = &t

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
	w.Db[t.ID] = &t
	log.Printf("Stopped and removed container %v for task %v\n", t.ContainerID, t.ID)

	return removeResult
}

func (w *Worker) UpdateTasks() {
	for id, t := range w.Db {
		if t.State == task.Running {
			resp := w.InspectTask(*t)
			if resp.Error != nil {
				fmt.Printf("ERROR: %v\n", resp.Error)
			}
			if resp.Container == nil {
				log.Printf("No container for running task %s\n", id)
				w.Db[id].State = task.Failed
			}
			if resp.Container.State.Status == "exited" {
				log.Printf("Container for task %s in non-running state %s", id, resp.Container.State.Status)
				w.Db[id].State = task.Failed
			}
			w.Db[id].HostPorts = resp.Container.NetworkSettings.NetworkSettingsBase.Ports // FIXME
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
