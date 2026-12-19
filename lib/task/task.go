package task

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"time"

	"github.com/docker/go-sdk/client"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	dockerclient "github.com/moby/moby/client"

	"github.com/google/uuid"
)

type State int

const (
	Pending State = iota
	Scheduled
	Running
	Completed
	Failed
)

var stateTransitionMap = map[State][]State{
	Pending:   []State{Scheduled},
	Scheduled: []State{Scheduled, Running, Failed},
	Running:   []State{Running, Completed, Failed},
	Completed: []State{},
	Failed:    []State{},
}

func Contains(states []State, state State) bool {
	for _, s := range states {
		if s == state {
			return true
		}
	}
	return false
}

func ValidStateTransition(src State, dst State) bool {
	return Contains(stateTransitionMap[src], dst)
}

type Task struct {
	ID            uuid.UUID
	ContainerID   string
	Name          string
	State         State
	Image         string
	Cpu           float64
	Memory        int64
	Disk          int64
	ExposedPorts  network.PortSet
	PortBindings  map[string]string
	HostPorts     network.PortMap
	RestartPolicy string
	StartTime     time.Time
	FinishTime    time.Time
	HealthCheck   string
	RestartCount  int
}

type TaskEvent struct {
	ID        uuid.UUID
	State     State
	Timestamp time.Time
	Task      Task
}

type Config struct {
	Name          string
	AttachStdin   bool
	AttachStdout  bool
	AttachStderr  bool
	ExposedPorts  network.PortSet
	PortBindings  network.PortMap
	Cmd           []string
	Image         string
	Cpu           float64
	Memory        int64
	Disk          int64
	Env           []string
	RestartPolicy string
}

type DockerInspectResponse struct {
	Error     error
	Container *container.InspectResponse
}

func (d *Docker) Inspect(containerID string) DockerInspectResponse {
	ctx := context.Background()

	resp, err := d.Client.ContainerInspect(
		ctx,
		containerID,
		dockerclient.ContainerInspectOptions{},
	)

	if err != nil {
		log.Printf("Error inspecting container %s: %v", containerID, err)

		return DockerInspectResponse{Error: err}
	}

	return DockerInspectResponse{
		Container: &resp.Container,
	}
}

type Docker struct {
	Client client.SDKClient
	Config Config
}

type DockerResult struct {
	Error       error
	Action      string
	ContainerId string
	Result      string
}

func NewConfig(t *Task) *Config {
	return &Config{
		Name:          t.Name,
		ExposedPorts:  t.ExposedPorts,
		Image:         t.Image,
		Cpu:           t.Cpu,
		Memory:        t.Memory,
		Disk:          t.Disk,
		RestartPolicy: t.RestartPolicy,
	}
}

func NewDocker(c *Config) *Docker {
	dc, err := client.New(context.Background())
	if err != nil {
		log.Printf("Error creating docker client %v", err)
	}
	return &Docker{
		Client: dc,
		Config: *c,
	}
}

func (d *Docker) Run(ctx context.Context) DockerResult {
	if d.Client == nil {
		return DockerResult{Error: fmt.Errorf("docker client is nil")}
	}

	if d.Config.Image == "" {
		return DockerResult{Error: fmt.Errorf("docker image is required")}
	}

	// Pull image.
	reader, err := d.Client.ImagePull(
		ctx,
		d.Config.Image,
		dockerclient.ImagePullOptions{},
	)
	if err != nil {
		return DockerResult{Error: fmt.Errorf("pull image %s: %w", d.Config.Image, err)}
	}

	if _, err := io.Copy(os.Stdout, reader); err != nil {
		reader.Close()
		return DockerResult{Error: fmt.Errorf("read image pull response: %w", err)}
	}
	if err := reader.Close(); err != nil {
		return DockerResult{Error: fmt.Errorf("close image pull response: %w", err)}
	}

	// Container configuration.
	cc := &container.Config{
		Image:        d.Config.Image,
		Cmd:          d.Config.Cmd,
		Env:          d.Config.Env,
		Tty:          false,
		AttachStdin:  d.Config.AttachStdin,
		AttachStdout: d.Config.AttachStdout,
		AttachStderr: d.Config.AttachStderr,
		ExposedPorts: d.Config.ExposedPorts,
	}

	// Host configuration.
	hc := &container.HostConfig{
		Resources: container.Resources{
			Memory:   d.Config.Memory,
			NanoCPUs: int64(math.Round(d.Config.Cpu * 1e9)),
		},
		RestartPolicy: container.RestartPolicy{
			Name: container.RestartPolicyMode(d.Config.RestartPolicy),
		},
		PortBindings:    d.Config.PortBindings,
		PublishAllPorts: len(d.Config.PortBindings) == 0,
	}

	// Create container.
	created, err := d.Client.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{
		Config:     cc,
		HostConfig: hc,
		Name:       d.Config.Name,
	})
	if err != nil {
		return DockerResult{
			Error: fmt.Errorf("create container: %w", err),
		}
	}

	// Start container.
	_, err = d.Client.ContainerStart(
		ctx,
		created.ID,
		dockerclient.ContainerStartOptions{},
	)
	if err != nil {
		return DockerResult{
			Error:       fmt.Errorf("start container %s: %w", created.ID, err),
			ContainerId: created.ID,
			Action:      "start",
		}
	}

	return DockerResult{
		ContainerId: created.ID,
		Action:      "start",
		Result:      "success",
	}
}

// Logs retrieves and copies the container's logs.
func (d *Docker) Logs(ctx context.Context, id string) error {
	out, err := d.Client.ContainerLogs(
		ctx,
		id,
		dockerclient.ContainerLogsOptions{
			ShowStdout: true,
			ShowStderr: true,
			Follow:     false,
		},
	)
	if err != nil {
		return fmt.Errorf("get container logs: %w", err)
	}
	defer out.Close()

	_, err = stdcopy.StdCopy(os.Stdout, os.Stderr, out)
	if err != nil {
		return fmt.Errorf("copy container logs: %w", err)
	}

	return nil
}

// Stop stops a container without removing it.
func (d *Docker) Stop(ctx context.Context, id string) DockerResult {
	_, err := d.Client.ContainerStop(
		ctx,
		id,
		dockerclient.ContainerStopOptions{},
	)
	if err != nil {
		return DockerResult{
			Error:  fmt.Errorf("stop container %s: %w", id, err),
			Action: "stop",
		}
	}

	return DockerResult{
		ContainerId: id,
		Action:      "stop",
		Result:      "success",
	}
}

// Remove removes a stopped container.
func (d *Docker) Remove(ctx context.Context, id string) DockerResult {
	_, err := d.Client.ContainerRemove(
		ctx,
		id,
		dockerclient.ContainerRemoveOptions{
			RemoveVolumes: true,
			Force:         false,
		},
	)
	if err != nil {
		return DockerResult{
			Error:  fmt.Errorf("remove container %s: %w", id, err),
			Action: "remove",
		}
	}

	return DockerResult{
		ContainerId: id,
		Action:      "remove",
		Result:      "success",
	}
}
