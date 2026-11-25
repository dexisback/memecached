// when a multi get request spans multiple servers, instead of fetching from them sequentially
// we fetch from all of them in parallel and wait for all to finish
// some requests depend on each other,
// Correct. We are not building dependent fetches, because memcached's protocol doesn't support them. dag is responsible for fetching parallely and then waiting bas
package router

import (
	"context"
	"sync"
)

type Task struct {
	Name string
	Run  func(ctx context.Context) error
	Deps []*Task
}

type DAG struct {
	tasks []*Task
}

func NewDAG() *DAG {
	return &DAG{}
}

func (d *DAG) AddTask(task *Task) {
	d.tasks = append(d.tasks, task)
}

func (d *DAG) Run(ctx context.Context) error {
	status := make(map[*Task]*statusHolder)
	for _, t := range d.tasks {
		status[t] = &statusHolder{done: make(chan struct{})}
	}

	var wg sync.WaitGroup
	for _, t := range d.tasks {
		wg.Add(1)
		go func(task *Task) {
			defer wg.Done()
			s := status[task]

			//wait for dependencies
			for _, dep := range task.Deps {
				depStatus := status[dep]
				select {
				case <-depStatus.done:
					if depStatus.err != nil {
						s.err = errDepFailed
						close(s.done)
						return
					}
				case <-ctx.Done():
					s.err = ctx.Err()
					close(s.done)
					return
				}
			}
			//run the tasks
			s.err = task.Run(ctx)
			close(s.done)
		}(t)
	}

	wg.Wait()

	// return the first error encountered
	for _, t := range d.tasks {
		if status[t].err != nil {
			return status[t].err
		}
	}
	return nil
}

type statusHolder struct {
	done chan struct{}
	err  error
}

var errDepFailed = &dagError{"dependency failed"}

type dagError struct{ msg string }

func (e *dagError) Error() string { return e.msg }
