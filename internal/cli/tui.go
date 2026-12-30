package cli

import (
	"errors"
	"os"

	"github.com/darioajr/kafko/internal/tui"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

func newTUICmd() *cobra.Command {
	return &cobra.Command{
		Use:   "tui",
		Short: "Launch the interactive Kafka TUI",
		Long: `Browse topics and tail messages interactively.

Keys (topic list): enter to tail, / to filter, q to quit
Keys (tail view):  esc to go back, / to filter, c to clear, q to quit`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// Log lines would corrupt the full-screen display.
			if f, ok := cmd.ErrOrStderr().(*os.File); ok && globalOpts.Verbose && term.IsTerminal(int(f.Fd())) {
				return errors.New("tui --verbose requires stderr to be redirected, for example 2>kafko.log")
			}
			opts, err := clientOptions(cmd)
			if err != nil {
				return err
			}
			return tui.Run(opts)
		},
	}
}
