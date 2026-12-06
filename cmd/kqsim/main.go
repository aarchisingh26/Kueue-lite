package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"kueuelite/sim"
)

const usage = "usage: kqsim gen -config <gen.json> | run -trace <trace.csv> -config <policy.json> | compare -trace <trace.csv> <policy.json> [more policies]"

func main() {
	out := bufio.NewWriter(os.Stdout)
	err := run(os.Args[1:], out)
	if ferr := out.Flush(); err == nil {
		err = ferr
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "kqsim:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	configPath := fs.String("config", "", "generator or policy config (JSON)")
	tracePath := fs.String("trace", "", "trace CSV")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "gen":
		return gen(*configPath, out)
	case "run":
		return runOne(*tracePath, *configPath, out)
	case "compare":
		return compare(*tracePath, fs.Args(), out)
	}
	return errors.New(usage)
}

func gen(configPath string, out io.Writer) error {
	f, err := os.Open(configPath)
	if err != nil {
		return err
	}
	defer f.Close()
	cfg, err := sim.ParseGenConfig(f)
	if err != nil {
		return err
	}
	return sim.WriteTrace(out, sim.Generate(cfg))
}

func runOne(tracePath, configPath string, out io.Writer) error {
	r, err := simulate(tracePath, configPath)
	if err != nil {
		return err
	}
	return r.WriteJSON(out)
}

func compare(tracePath string, configPaths []string, out io.Writer) error {
	if len(configPaths) == 0 {
		return errors.New(usage)
	}
	var reports []sim.NamedReport
	for _, p := range configPaths {
		r, err := simulate(tracePath, p)
		if err != nil {
			return err
		}
		name := strings.TrimSuffix(filepath.Base(p), filepath.Ext(p))
		reports = append(reports, sim.NamedReport{Name: name, Report: r})
	}
	return sim.WriteComparison(out, reports)
}

func simulate(tracePath, configPath string) (sim.Report, error) {
	tf, err := os.Open(tracePath)
	if err != nil {
		return sim.Report{}, err
	}
	defer tf.Close()
	jobs, err := sim.ReadTrace(tf)
	if err != nil {
		return sim.Report{}, err
	}
	cf, err := os.Open(configPath)
	if err != nil {
		return sim.Report{}, err
	}
	defer cf.Close()
	cfg, err := sim.ParseConfig(cf)
	if err != nil {
		return sim.Report{}, fmt.Errorf("%s: %w", configPath, err)
	}
	return sim.Run(cfg, jobs)
}
