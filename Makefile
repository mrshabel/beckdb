.PHONY: test bench bench-memory proto build

# run all test suites
test:
	go test ./... -v -race -timeout=5m

# run integration test suites
test-integration:
	go test -tags integration ./... -v -race -timeout=5m

# benchmark application performance
bench:
	go test -bench=.

# benchmark memory profiling
bench-memory:
	go test -bench=. -benchmem

bench-server:
	redis-benchmark -p 6379 -t set,get -n 100000 -c 50 -d 256

# generate code from protobuf
proto:
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		./proto/beckdb.proto


# build source code		
build:
	@mkdir -p bin
	go build -o ./bin/server ./cmd/server