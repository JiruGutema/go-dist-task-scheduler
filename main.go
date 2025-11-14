package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)
// Task represents a unit of work.
type Task struct {
	id   int
	data string
}

// Worker processes tasks. If failed, task goes to failChan.
func worker(id int, taskChan <-chan Task, wg *sync.WaitGroup, failChan chan<- Task, doneChan chan<- int) {
	defer wg.Done()

	for task := range taskChan {
		fmt.Printf("[Worker %d] Started Task %d (%s)\n", id, task.id, task.data)

		// Simulate random failure (30% chance)
		if rand.Float32() < 0.3 {
			fmt.Printf("[Worker %d] FAILED Task %d\n", id, task.id)
			failChan <- task
			continue
		}

		// Simulate processing time
		time.Sleep(time.Duration(rand.Intn(3)+1) * time.Second)

		// Successful completion
		fmt.Printf("[Worker %d] Completed Task %d\n", id, task.id)
		doneChan <- task.id
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	// Original tasks
	tasks := []Task{
		{id: 1, data: "Task 1"},
		{id: 2, data: "Task 2"},
		{id: 3, data: "Task 3"},
		{id: 4, data: "Task 4"},
		{id: 5, data: "Task 5"},
	}

	// Channels
	taskChan := make(chan Task, len(tasks))
	failChan := make(chan Task)
	doneChan := make(chan int)

	var wg sync.WaitGroup

	// Number of workers
	numWorkers := 3
	fmt.Println("Starting workers...")

	// Spawn workers
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, taskChan, &wg, failChan, doneChan)
	}

	// Retry tracking
	maxRetries := 3
	retryCount := make(map[int]int)

	// Round-robin counter
	currentWorker := 0

	// Distribute tasks using round-robin
	fmt.Println("Assigning tasks using round-robin...")
	for _, task := range tasks {
		fmt.Printf("[Main] Assign → Worker %d Task %d\n", (currentWorker%numWorkers)+1, task.id)
		taskChan <- task
		currentWorker++
	}

	// Track completion
	totalTasks := len(tasks)
	completed := 0

	// Handle failures & completions
	go func() {
		for {
			select {
			case failed := <-failChan:
				retryCount[failed.id]++

				if retryCount[failed.id] > maxRetries {
					fmt.Printf("[Main] Task %d exceeded max retries (%d). Dropping.\n", failed.id, maxRetries)
					completed++ // marked as finished but failed
					if completed == totalTasks {
						close(doneChan)
					}
					continue
				}

				fmt.Printf("[Main] Retry %d for Task %d → Redistributing\n", retryCount[failed.id], failed.id)

				// Reassign using round-robin
				fmt.Printf("[Main] Assign → Worker %d Task %d\n", (currentWorker%numWorkers)+1, failed.id)
				taskChan <- failed
				currentWorker++

			case id := <-doneChan:
				completed++
				fmt.Printf("[Main] Task %d marked as completed (%d/%d)\n", id, completed, totalTasks)

				if completed == totalTasks {
					close(taskChan)
					return
				}
			}
		}
	}()

	// Wait for all workers
	wg.Wait()
	fmt.Println("All tasks finished (either completed or dropped).")
}
