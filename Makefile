GO ?= go
PYTHON ?= python3
NPM ?= npm
GOBUILD = $(GO) build -mod=readonly -trimpath

.PHONY: build server demo test vet smoke check browsers install-browsers release release-all verify-release

build:
	@mkdir -p bin
	$(GOBUILD) -o ./bin/ ./cmd/...

server:
	@mkdir -p bin
	$(GOBUILD) -o ./bin/open-vlogs ./cmd/open-vlogs

demo: server
	./bin/open-vlogs -demo

vet:
	$(GO) mod verify
	$(GO) vet -mod=readonly ./...

test:
	$(GO) test -mod=readonly -race -count=1 ./...

smoke: build
	$(PYTHON) tests/cluster/smoke.py
	$(PYTHON) tests/cluster/rebalance.py
	$(PYTHON) cmd/ovbackup/smoke.py

check: vet test smoke

install-browsers:
	cd tests/browser && $(NPM) ci && $(NPM) exec -- playwright install chromium webkit

browsers: server
	cd tests/browser && OV_BROWSER=chromium $(NPM) test
	cd tests/browser && OV_BROWSER=webkit $(NPM) test

# Build from the last committed revision. No source or binary is uploaded.
release:
	$(PYTHON) scripts/release.py

release-all:
	$(PYTHON) scripts/release.py --all

verify-release:
	$(PYTHON) scripts/release.py --verify
