package cli

import (
	"errors"
	"fmt"
	"os"
	"strings"

	flag "github.com/spf13/pflag"
)

// ParseEnv checks --env values. A name without a value takes it from doze's own
// environment, which keeps secrets out of the shell's history.
func ParseEnv(args []string) ([]string, error) {
	var env []string
	for _, arg := range args {
		name, _, hasValue := strings.Cut(arg, "=")
		if name == "" {
			return nil, fmt.Errorf("--env %q must look like NAME=value", arg)
		}
		if !hasValue {
			value, ok := os.LookupEnv(name)
			if !ok {
				return nil, fmt.Errorf("--env %s has no value, and %s is not set here", name, name)
			}
			arg = name + "=" + value
		}
		env = append(env, arg)
	}
	return env, nil
}

// ParseExec allows doze's flags before the actor's name and right after it.
// Everything from the command on belongs to the command.
func ParseExec(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetInterspersed(false)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	rest := fs.Args()
	if len(rest) < 2 {
		return rest, nil
	}
	name, command := rest[0], rest[1:]
	if command[0] == "--" {
		command = command[1:]
	} else if strings.HasPrefix(command[0], "-") {
		if err := fs.Parse(command); err != nil {
			return nil, err
		}
		command = fs.Args()
	}
	return append([]string{name}, command...), nil
}

// Parse reports whether help was asked for, and so printed.
func Parse(fs *flag.FlagSet, args []string) (help bool, err error) {
	err = fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return true, nil
	}
	return false, err
}

func NewFlags(cmd string) *flag.FlagSet {
	return flag.NewFlagSet("doze "+cmd, flag.ContinueOnError)
}

// Confirm asks on the terminal, and refuses when there is nobody to ask.
func Confirm(cluster string) func(string) (bool, error) {
	return func(question string) (bool, error) {
		if fi, err := os.Stdin.Stat(); err != nil || fi.Mode()&os.ModeCharDevice == 0 {
			return false, errors.New("this needs --yes when there is no terminal to ask on")
		}
		fmt.Fprintf(os.Stderr, "%s on %s? [y/N] ", question, cluster)
		var answer string
		fmt.Scanln(&answer)
		return answer == "y" || answer == "yes", nil
	}
}
