.PHONY: test test-integration bench lint build clean format

build:
	go build -o bin/binance-collector ./cmd/binance-collector/main.go

test:
	go test -v -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	golangci-lint run

format:
	go fmt ./...

clean:
	rm -rf bin/
