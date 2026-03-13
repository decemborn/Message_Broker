package main

type Message struct {
	Topic   string
	Payload any
}

type Subscriber struct {
	Channel     chan any
	Unsubscribe chan bool
}
