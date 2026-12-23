/*
Copyright © 2026 NAME HERE <EMAIL ADDRESS>
*/
package cmd

import (
	"cube/task"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"text/tabwriter"
	"time"

	"github.com/docker/go-units"
	"github.com/spf13/cobra"
)

// statusCmd represents the status command
var statusCmd = &cobra.Command{
	Use:   "status",
	Short: "Status command to list tasks.",
	Long: `cube status command.
	The status command allows a user to get the status of tasks from
	➥ the Cube manager.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		manager, err := cmd.Flags().GetString("manager")
		if err != nil {
			return err
		}

		url := fmt.Sprintf("http://%s/tasks", manager)

		client := &http.Client{
			Timeout: 5 * time.Second,
		}

		resp, err := client.Get(url)
		if err != nil {
			return fmt.Errorf("fetching tasks: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("manager returned status %d", resp.StatusCode)
		}

		var tasks []*task.Task

		if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
			return fmt.Errorf("decoding tasks: %w", err)
		}

		w := tabwriter.NewWriter(os.Stdout, 0, 0, 5, ' ', 0)

		fmt.Fprintln(w, "ID\tNAME\tSTARTED\tSTATE\tCONTAINER ID\tIMAGE")

		for _, t := range tasks {
			if t == nil {
				continue
			}

			start := "N/A"

			if !t.StartTime.IsZero() {
				start = fmt.Sprintf(
					"%s ago",
					units.HumanDuration(time.Since(t.StartTime)),
				)
			}

			fmt.Fprintf(
				w,
				"%s\t%s\t%s\t%s\t%s\t%s\n",
				t.ID,
				t.Name,
				start,
				t.State,
				t.ContainerID,
				t.Image,
			)
		}

		return w.Flush()
	},
}

func init() {
	rootCmd.AddCommand(statusCmd)
	statusCmd.Flags().StringP("manager", "m", "localhost:5555", "Manager to talk to")
}
