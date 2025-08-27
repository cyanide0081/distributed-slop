package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

const (
	coordinatorEventLoopCooldown = 1 * time.Second
	coordinatorLifetime = 1 * time.Minute
	minProcessTime = 5 * time.Second
	maxProcessTime = 15 * time.Second
	minConsumptionTime = 10 * time.Second
	maxConsumptionTime  = 25 * time.Second
	processCreationCooldown = 40 * time.Second
)

type Request struct {
	process *Process
	timestamp time.Time
}

type Coordinator struct {
	id Id
	active bool
	resource []byte
	processes []*Process
	queue []Request
	mutex sync.Mutex
}

type Process struct {
	id Id
	coordinator *Coordinator
	channel chan *Coordinator // NOTE(cya): for getting coordinator ids
}

func (p *Process) requestAccess() {
	select {
	case v := <-p.channel:
		p.coordinator = v
	default:
	}

	c := p.coordinator

	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.active {
		requestTime := time.Now()
		c.queue = append(c.queue, Request{p, requestTime})

		printEvent(fmt.Sprintf(
			"requested access (queue length: %v)",
			len(c.queue),
		), p.id)
	}
}

func (c *Coordinator) serveRequest() {
	p := c.queue[0].process

	c.mutex.Lock()
	defer c.mutex.Unlock()

	accessTime := time.Now()
	printEvent("accessing resource", p.id)

	time.Sleep(getRandomInterval(minProcessTime, maxProcessTime))
	c.resource = append(c.resource, byte(rand.Uint32() % 256))

	elapsed := time.Since(accessTime)
	printEvent(fmt.Sprintf("released resource (after %v)", elapsed), p.id)

	c.queue = c.queue[1:]
}

func format(t time.Time) string {
	return t.Format(time.RFC3339)
}

func getRandomInterval(min, max time.Duration) time.Duration {
	return min + time.Duration(rand.Intn(int(max - min)))
}

func (c *Coordinator) yield() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.active = false
	id := c.id

	// NOTE(cya): pop itself from the list of processes
	index := c.findOwnIndex()
	end := len(c.processes) - 1
	c.processes[index] = c.processes[end]
	c.processes = c.processes[:end]

	printEvent("(coordinator) has timed out", id)
}

func (c *Coordinator) findOwnIndex() int {
	for i, p := range c.processes {
		if p.id == c.id {
			return i
		}
	}

	return -1
}

func (c *Coordinator) elect() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if len(c.processes) > 0 {
		newCoordinatorIndex := rand.Intn(len(c.processes))
		c.id = c.processes[newCoordinatorIndex].id
		c.active = true

		announceCoordinator(c.id)
	}
}

func (p *Process) becomeCoordinator() {
	c := p.coordinator

	c.mutex.Lock()
	c.id = p.id
	c.active = true
	c.mutex.Unlock()

	announceCoordinator(c.id)
	c.goBroadcastYourself()
}

func (c *Coordinator) goBroadcastYourself() {
	for _, p := range c.processes {
		p.channel <- c
	}
}

func createProcess(c *Coordinator) {
	p := &Process{
		id: generateId(),
		coordinator: c,
		channel: make(chan *Coordinator),
	}

	c.mutex.Lock()
	c.processes = append(c.processes, p)
	if !c.active {
		c.id = p.id
		c.active = true
		announceCoordinator(c.id)
	}

	c.mutex.Unlock()

	for {
		time.Sleep(getRandomInterval(minConsumptionTime, maxConsumptionTime))
		if c.active {
			p.requestAccess()
		}
	}
}

func announceCoordinator(id Id) {
	printEvent("is now the coordinator", id)
}

func printEvent(msg string, actorId Id) {
	fmt.Printf("[%v] %16X %s\n", format(time.Now()), actorId, msg)
}

type Id uint64

func generateId() Id {
	return Id(rand.Uint64())
}

func main() {
	c := &Coordinator{active: false}
	go func() {
		for {
			time.Sleep(coordinatorLifetime)
			c.yield()

			time.Sleep(time.Second)
			c.elect()
		}
	}()

	go func() {
		for {
			if c.active && len(c.queue) > 0 {
				c.serveRequest()
			}

			time.Sleep(coordinatorEventLoopCooldown)
		}
	}()

	for {
		go createProcess(c)
		time.Sleep(processCreationCooldown)
	}
}
