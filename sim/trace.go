package sim

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"

	"kueuelite/engine"
)

var traceHeader = []string{"submit_s", "duration_s", "queue", "priority", "pods", "cpu_milli", "memory_bytes", "gpu"}

type Job struct {
	ID       engine.WorkloadID
	Submit   time.Duration
	Duration time.Duration
	Queue    string
	Priority int32
	Pods     int64
	PerPod   engine.Vector
}

func (j Job) Request() engine.Vector {
	var v engine.Vector
	for r := range v {
		v[r] = j.PerPod[r] * j.Pods
	}
	return v
}

func ReadTrace(r io.Reader) ([]Job, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = len(traceHeader)
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("read trace header: %w", err)
	}
	for i, h := range traceHeader {
		if header[i] != h {
			return nil, fmt.Errorf("trace header column %d: got %q, want %q", i, header[i], h)
		}
	}
	var jobs []Job
	for row := 1; ; row++ {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return jobs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read trace row %d: %w", row, err)
		}
		j, err := parseJob(rec, row)
		if err != nil {
			return nil, fmt.Errorf("trace row %d: %w", row, err)
		}
		jobs = append(jobs, j)
	}
}

func parseJob(rec []string, row int) (Job, error) {
	submit, err1 := parseSeconds(rec[0])
	duration, err2 := parseSeconds(rec[1])
	prio, err3 := strconv.ParseInt(rec[3], 10, 32)
	pods, err4 := strconv.ParseInt(rec[4], 10, 64)
	cpu, err5 := strconv.ParseInt(rec[5], 10, 64)
	mem, err6 := strconv.ParseInt(rec[6], 10, 64)
	gpu, err7 := strconv.ParseInt(rec[7], 10, 64)
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7); err != nil {
		return Job{}, err
	}
	if duration <= 0 || pods < 1 || cpu < 0 || mem < 0 || gpu < 0 || rec[2] == "" {
		return Job{}, fmt.Errorf("invalid values %v", rec)
	}
	return Job{
		ID:       engine.WorkloadID(fmt.Sprintf("%s/job-%06d", rec[2], row)),
		Submit:   submit,
		Duration: duration,
		Queue:    rec[2],
		Priority: int32(prio),
		Pods:     pods,
		PerPod:   engine.Vector{cpu, mem, gpu},
	}, nil
}

func parseSeconds(s string) (time.Duration, error) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, err
	}
	if f < 0 || math.IsNaN(f) || f > math.MaxInt64/float64(time.Second) {
		return 0, fmt.Errorf("seconds %q out of range", s)
	}
	return time.Duration(math.Round(f*1000)) * time.Millisecond, nil
}

func WriteTrace(w io.Writer, jobs []Job) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(traceHeader); err != nil {
		return fmt.Errorf("write trace header: %w", err)
	}
	for _, j := range jobs {
		rec := []string{
			formatSeconds(j.Submit),
			formatSeconds(j.Duration),
			j.Queue,
			strconv.FormatInt(int64(j.Priority), 10),
			strconv.FormatInt(j.Pods, 10),
			strconv.FormatInt(j.PerPod[engine.CPU], 10),
			strconv.FormatInt(j.PerPod[engine.Memory], 10),
			strconv.FormatInt(j.PerPod[engine.GPU], 10),
		}
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("write trace row %s: %w", j.ID, err)
		}
	}
	cw.Flush()
	return cw.Error()
}

func formatSeconds(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
}
