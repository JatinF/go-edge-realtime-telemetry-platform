.PHONY: test race vet bench build

test:
	go test ./...

race:
	go test -race -count=1 ./...

vet:
	go vet ./...

bench:
	go test -bench=. -benchmem ./...

record:
	@echo "Set EDGE_RECORD_BENCH=1 and EDGE_HW_* from a live hardware read. This target does not invent numbers."
	go test -count=1 -timeout 180s ./tests/load/

build:
	go build -o bin/ ./cmd/...
