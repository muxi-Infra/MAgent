.PHONY: fmt fmt-check vet test build lint check smoke-up smoke-test smoke-down smoke-api

fmt:
	gofmt -w .

fmt-check:
	@test -z "$$(gofmt -l .)" || (echo "以下文件需要格式化:" && gofmt -l . && exit 1)

build:
	go build ./...
	go build -C example/cli_chat -o /dev/null .

vet:
	go vet ./...
	go vet -tags integration ./...
	go vet -C example/cli_chat .

test:
	go test -race ./...
	go test -C example/cli_chat -race ./...

lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint 未安装，跳过 lint（建议通过 brew install golangci-lint 安装）"; \
	fi

check: fmt-check build vet test

smoke-up:
	./scripts/smoke-env.sh up

smoke-test:
	./scripts/smoke-test.sh

smoke-down:
	./scripts/smoke-env.sh down

smoke-api:
	@bash -c 'trap "./scripts/smoke-env.sh down" EXIT INT TERM; ./scripts/smoke-env.sh up && ./scripts/smoke-test.sh'
