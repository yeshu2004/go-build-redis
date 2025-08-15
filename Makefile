build:	
	@go build -o bin/go-build-redis

run: build
	@./bin/go-build-redis

test:
	@go test -v ./...