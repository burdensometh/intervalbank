.PHONY: test build demo

test:
	go test ./...

build:
	go build ./cmd/intervalbank

demo:
	go run ./cmd/intervalbank -data ./var/demo < examples/session.jsonl
