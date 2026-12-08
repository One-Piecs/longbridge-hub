.PHONY: test vet build persist-test sdk-test verify

test:
	go test -race -count=1 ./...
vet:
	go vet ./...
build:
	go build -o bin/hub-demo ./cmd/hub-demo
persist-test:
	cd persist && go mod tidy -diff && go test -race -count=1 ./... && go vet ./...
sdk-test:
	cd live && go mod tidy -diff && go test -race -count=1 ./... && go vet ./... && go build -o /dev/null .
verify:
	bash scripts/verify.sh
