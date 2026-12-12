# Meridian developer tasks. Run `make help` for a list.

SHELL := /bin/bash
.DEFAULT_GOAL := help

# Development tools are pinned in tools/go.mod and run with `go tool`.
GOTOOL := go tool -modfile=tools/go.mod
# Keep local runs in the same FIPS 140-3 mode as CI, even if go.mod's default
# changes.
export GODEBUG := fips140=only
# Releases are built against the certified FIPS 140-3 module, so tests and
# builds use it too.
FIPS := GOFIPS140=certified
# Every binary is a pure-Go static build, and cgo is not allowed. Only
# test-race turns it on, because the race detector needs it on Linux.
export CGO_ENABLED := 0
# The tests are built with the paramcheck tag, which no binary is: a
# problem built without a param its kind declares, which foundation would
# send as invalid, then ends the test binary where it is built
# (problems/paramcheck.go).
TESTTAGS := -tags paramcheck

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: check
check: tidy-check lint vulncheck cgo-check vet-cross test test-race test-386 bench build wasm ## Run all checks, tests and builds

.PHONY: tidy-check
tidy-check: ## Verify both Go modules are tidy
	go mod tidy -diff
	cd tools && go mod tidy -diff

.PHONY: lint
lint: ## Lint Go code
	$(GOTOOL) golangci-lint run ./...

.PHONY: fmt
fmt: ## Format Go code
	$(GOTOOL) golangci-lint fmt

.PHONY: vulncheck
vulncheck: ## Check dependencies and the standard library for known vulnerabilities
	$(GOTOOL) govulncheck ./...

# The systems besides Linux that the meridian command and its worker build
# for, with code of their own, which CI can't run: vet-cross compiles it,
# tests included, and cgo-check checks it.
CROSS_OS := darwin freebsd openbsd netbsd
# 32-bit FreeBSD passes procctl's 64-bit argument differently on each
# architecture, so each is vetted. Windows isn't a target, but is vetted
# too, so that what only builds on Unix says so.
CROSS_TARGETS := darwin/amd64 darwin/arm64 freebsd/amd64 freebsd/386 freebsd/arm openbsd/amd64 netbsd/amd64 windows/amd64

.PHONY: cgo-check
cgo-check: ## Verify that no package or dependency uses cgo
	@for os in linux $(CROSS_OS); do \
		pkgs=$$(GOOS=$$os CGO_ENABLED=1 go list -deps -test -f '{{if and .CgoFiles (not .Standard)}}{{.ImportPath}}{{end}}' ./...) || exit 1; \
		if [ -n "$$pkgs" ]; then echo "cgo is not allowed, but these packages use it on $$os:"; echo "$$pkgs"; exit 1; fi; \
	done

.PHONY: vet-cross
vet-cross: ## Compile and vet the code for macOS, the BSDs and Windows, tests included
	@for target in $(CROSS_TARGETS); do \
		echo "GOOS=$${target%/*} GOARCH=$${target#*/} go vet ./..."; \
		GOOS=$${target%/*} GOARCH=$${target#*/} go vet ./... || exit 1; \
	done

.PHONY: test
test: ## Run tests
	$(FIPS) go test $(TESTTAGS) -shuffle=on -cover ./...

# test-386 first builds and runs a small test binary for 32-bit x86, which
# x86-64 Linux runs natively unless its kernel was built or booted without
# 32-bit support, and macOS doesn't. Where that fails, it says why and skips
# the tests, except in CI, which must run them.
.PHONY: test-386
test-386: ## Run tests on 32-bit x86, where an int is 32 bits, if this machine runs its programs
	@probe=$$(mktemp -d) && trap 'rm -rf "$$probe"' EXIT && \
	if ! out=$$($(FIPS) GOARCH=386 go test -c -o "$$probe/probe.test" ./internal/jsonptr 2>&1 && \
		"$$probe/probe.test" -test.run='^$$' 2>&1); then \
		echo "test-386: this machine can't build or run 32-bit x86 programs:"; echo "$$out"; \
		if [ -n "$$CI" ]; then exit 1; fi; \
		echo "test-386: skipped"; exit 0; \
	fi && \
	echo '$(FIPS) GOARCH=386 go test $(TESTTAGS) -shuffle=on ./...' && \
	$(FIPS) GOARCH=386 go test $(TESTTAGS) -shuffle=on ./...

# test-openssh runs the tests that check the ssh backend against OpenSSH's
# sshd, which SSHD names by its absolute path, as well as against the SSH
# server the tests run in process: each starts the sshd as this machine's
# user, on a port of the loopback interface, with a host key, a config and
# the keys it accepts made for that test alone (internal/opensshtest). Where
# there is no sshd, it says so and skips them, except in CI, which must run
# them.
SSHD ?= /usr/sbin/sshd
OPENSSH_TESTS := ^(TestServer|TestOpenSSH.*|TestSSH.*)$$
.PHONY: test-openssh
test-openssh: ## Run the ssh backend's tests against OpenSSH's sshd, which SSHD names
	@if [ ! -x "$(SSHD)" ]; then \
		echo "test-openssh: no sshd at $(SSHD)"; \
		if [ -n "$$CI" ]; then exit 1; fi; \
		echo "test-openssh: skipped"; exit 0; \
	fi && \
	echo "$(FIPS) MERIDIAN_TEST_SSHD=$(SSHD) go test $(TESTTAGS) -count=1 -run '$(OPENSSH_TESTS)' ./internal/opensshtest ./backend/ssh/... ./cmd/meridian" && \
	$(FIPS) MERIDIAN_TEST_SSHD=$(SSHD) go test $(TESTTAGS) -count=1 -run '$(OPENSSH_TESTS)' ./internal/opensshtest ./backend/ssh/... ./cmd/meridian

# test-slurm runs the tests that check the slurm backend against a real
# Slurm cluster: Ubuntu 24.04's Slurm 23.11, one node, n1, in a container
# of the image internal/slurmtest/testdata's Dockerfile describes, built
# here, or taken as it is already loaded where SLURM_IMAGE_BUILT is 1, as
# CI loads it from its cache, and set up by its entrypoint.sh, which bash
# runs from the repository mounted in the container, so that a change to
# it needs no new image. The image is built from the Dockerfile alone,
# with no context, so that it can hold nothing else of the repository's,
# which CI's cache, keyed by the Dockerfile, would miss. The container is privileged, in a cgroup namespace of
# its own, so that Slurm can limit each job's memory in a cgroup of its
# own, as the out-of-memory test needs. The tests' binaries are built
# here, as this user, and run in the container as its user alice, who has
# this user's uid and gid, from their packages' directories in the
# repository, which is mounted read-only, with MERIDIAN_TEST_SLURM set,
# which they skip without (internal/slurmtest). SLURM_ACCOUNTING=1 has the
# cluster keep accounting, with slurmdbd; and SLURM_TESTFLAGS are the
# binaries' flags, beside the -test.v each runs with, so that a test that
# skips fails the target: every test that needs the cluster runs in it.
# Where there is no Docker, it says so and skips them, except in CI, which
# must run them. The image it built is run by its ID, and one already
# loaded is never pulled, so that the tests run in this repository's
# cluster. The container goes as the target ends, with the cluster's logs
# shown after the tests' output where a test failed. SLURM_TESTS are each
# one's package's directory and the tests of it that need the cluster.
SLURM_IMAGE := meridian-test-slurm
# Docker's command and its plugins, as buildx, are Go programs, which the
# FIPS mode exported above isn't for: buildx doesn't start in it.
DOCKER := env -u GODEBUG docker
SLURM_ACCOUNTING ?= 0
SLURM_IMAGE_BUILT ?= 0
SLURM_TESTFLAGS ?=
SLURM_TESTS := backend/slurm:^TestLive backend/batch:^TestLive cmd/meridian:^TestSlurmLive
.PHONY: test-slurm
test-slurm: ## Run the slurm backend's tests against a real Slurm cluster, in Docker; SLURM_ACCOUNTING=1 with accounting
	@if ! command -v docker >/dev/null || ! $(DOCKER) info >/dev/null 2>&1; then \
		echo "test-slurm: no Docker to run a Slurm cluster in"; \
		if [ -n "$$CI" ]; then exit 1; fi; \
		echo "test-slurm: skipped"; exit 0; \
	fi && \
	case "$(SLURM_ACCOUNTING)" in 0|1) ;; *) echo "test-slurm: SLURM_ACCOUNTING is 0 or 1, not $(SLURM_ACCOUNTING)"; exit 1;; esac && \
	image=$(SLURM_IMAGE) && \
	if [ "$(SLURM_IMAGE_BUILT)" != 1 ]; then \
		echo "docker build -t $(SLURM_IMAGE) - < internal/slurmtest/testdata/Dockerfile"; \
		image=$$($(DOCKER) build -q -t $(SLURM_IMAGE) - < internal/slurmtest/testdata/Dockerfile) || exit 1; \
	fi && \
	bin=$$(mktemp -d) && name=$(SLURM_IMAGE)-$$$$ && \
	trap '$(DOCKER) rm -f "$$name" >/dev/null 2>&1; rm -rf "$$bin"' EXIT && \
	for t in $(SLURM_TESTS); do \
		pkg=$${t%:*}; \
		echo "$(FIPS) go test $(TESTTAGS) -c -o $$bin/$${pkg//\//-}.test ./$$pkg"; \
		$(FIPS) go test $(TESTTAGS) -c -o "$$bin/$${pkg//\//-}.test" "./$$pkg" || exit 1; \
	done && \
	echo "docker run --privileged --cgroupns=private --hostname n1 $(SLURM_IMAGE), with accounting $(SLURM_ACCOUNTING)" && \
	$(DOCKER) run -d --pull=never --init --name "$$name" --privileged --cgroupns=private --hostname n1 \
		--entrypoint /bin/bash \
		-e TEST_UID="$$(id -u)" -e TEST_GID="$$(id -g)" -e ACCOUNTING=$(SLURM_ACCOUNTING) \
		-v "$$bin:/meridian-tests:ro" -v "$(CURDIR):/meridian:ro" \
		"$$image" /meridian/internal/slurmtest/testdata/entrypoint.sh >/dev/null || exit 1; \
	for i in $$(seq 180); do \
		if [ "$$($(DOCKER) inspect -f '{{.State.Running}}' "$$name")" != true ]; then \
			echo "test-slurm: the cluster didn't start:"; $(DOCKER) logs "$$name" 2>&1 | tail -n 30; exit 1; \
		fi; \
		$(DOCKER) exec "$$name" test -e /run/meridian-slurm/ready && break; \
		if [ $$i = 180 ]; then echo "test-slurm: the cluster isn't ready after 3 minutes:"; $(DOCKER) logs "$$name" 2>&1 | tail -n 30; exit 1; fi; \
		sleep 1; \
	done && \
	for t in $(SLURM_TESTS); do \
		pkg=$${t%:*}; run=$${t#*:}; \
		echo "cd $$pkg && $${pkg//\//-}.test -test.run '$$run'$(if $(SLURM_TESTFLAGS), $(SLURM_TESTFLAGS)), as alice in the cluster"; \
		out="$$bin/$${pkg//\//-}.out"; \
		$(DOCKER) exec -u alice -w "/meridian/$$pkg" -e HOME=/home/alice -e CI \
			-e MERIDIAN_TEST_SLURM=1 -e MERIDIAN_TEST_SLURM_ACCOUNTING=$(SLURM_ACCOUNTING) -e GODEBUG="$$GODEBUG" \
			"$$name" "/meridian-tests/$${pkg//\//-}.test" -test.run "$$run" -test.timeout 15m -test.v $(SLURM_TESTFLAGS) 2>&1 | tee "$$out"; \
		status=$${PIPESTATUS[0]}; \
		if [ $$status = 0 ] && grep -qF 'testing: warning: no tests to run' "$$out"; then \
			echo "test-slurm: $$pkg has no tests that match $$run"; status=1; \
		fi; \
		if [ $$status = 0 ] && grep -qE '^ *--- SKIP' "$$out"; then \
			echo "test-slurm: of $$pkg, these skipped, which need the cluster they have:"; grep -E '^ *--- SKIP' "$$out"; status=1; \
		fi; \
		if [ $$status != 0 ]; then \
			for log in slurmctld slurmd slurmdbd sshd; do \
				echo "--- the cluster's $$log.log:"; $(DOCKER) exec "$$name" tail -n 100 "/var/log/slurm/$$log.log" 2>/dev/null; \
			done; \
			echo "--- the tests that failed:"; grep -E '^ *--- FAIL|^ *(panic|FAIL)' "$$out"; \
			exit 1; \
		fi; \
	done

# test-sessions runs the tests of who has the port a session's service is
# at, and of serving sessions, which CI runs on macOS too: elsewhere, the
# parser of macOS's list of TCP sockets meets only fixtures, made from its
# headers, and there it meets a real kernel's list.
SESSION_TESTS := ^TestSession
.PHONY: test-sessions
test-sessions: ## Run the tests of serving sessions, and of who listens where one points
	$(FIPS) go test $(TESTTAGS) -count=1 ./internal/sockowner/... ./internal/sessionproxy
	$(FIPS) go test $(TESTTAGS) -count=1 -run '$(SESSION_TESTS)' ./cmd/meridian/internal/local

# test-root runs the tests that need root, which start a listener as
# another user, to check that the system says it is theirs, and that a
# session isn't passed on to it (internal/sockownertest). Their binaries
# are built as this user, with this user's caches, into a directory of
# this user's that mktemp makes, which no other user can write to or name
# first, and only they run as root, through sudo, from their packages'
# directories, as go test runs them, so that root leaves nothing in the
# caches. MERIDIAN_TEST_ROOT has them fail, rather than skip, where they
# don't run as root after all; and each must say it passed, so that one
# renamed, which -test.run would find nothing of, fails too.
# ROOT_TESTS are each one's package's directory and its name.
ROOT_TESTS := internal/sockowner:TestOwnerOfAnotherUser cmd/meridian/internal/local:TestSessionDialerRefusesAnotherUser
.PHONY: test-root
test-root: ## Run the tests that need root, through sudo, from binaries built as this user
	@bin=$$(mktemp -d) && trap 'rm -rf "$$bin"' EXIT && \
	for t in $(ROOT_TESTS); do \
		echo "$(FIPS) go test $(TESTTAGS) -c -o $$bin/$${t#*:}.test ./$${t%:*}"; \
		$(FIPS) go test $(TESTTAGS) -c -o "$$bin/$${t#*:}.test" "./$${t%:*}" || exit 1; \
	done && \
	for t in $(ROOT_TESTS); do \
		dir=$${t%:*}; name=$${t#*:}; \
		echo "cd $$dir && sudo env GODEBUG=$$GODEBUG MERIDIAN_TEST_ROOT=1 $$bin/$$name.test -test.run '^$$name\$$' -test.v"; \
		out=$$(cd "$$dir" && sudo env GODEBUG="$$GODEBUG" MERIDIAN_TEST_ROOT=1 "$$bin/$$name.test" -test.run "^$$name\$$" -test.v 2>&1); status=$$?; \
		printf '%s\n' "$$out"; \
		if [ $$status -ne 0 ] || ! grep -qF -- "--- PASS: $$name (" <<<"$$out"; then \
			echo "test-root: $$name didn't pass as root"; exit 1; \
		fi; \
	done

.PHONY: bench
bench: ## Run each benchmark once, to check that it still runs
	$(FIPS) go test -run='^$$' -bench=. -benchtime=1x ./...

# On a slow hosted runner, the slowest packages under the race detector take
# over half of go test's default 10 minutes, so the limit is 15.
#
# A process built with the race detector sleeps a second before it exits
# (GORACE's atexit_sleep_ms), and the tests start many: a worker for each
# job, meridian host, and the command itself. Without the sleep, the
# meridian command's tests take a third less time. A race found before the
# process exits is reported in full, and fails it, either way; what the
# sleep adds is a second for goroutines still running as it exits, such as
# those a test left running, to race. That is lost, as such races in the
# processes the tests start were anyway: nothing checks how a worker
# exits. The caller's GORACE comes after, so it can set the sleep again.
.PHONY: test-race
test-race: ## Run tests with the race detector (needs cgo and a C compiler on Linux)
	$(FIPS) CGO_ENABLED=1 GORACE="atexit_sleep_ms=0 $${GORACE:-}" go test $(TESTTAGS) -race -shuffle=on -timeout=15m ./...

.PHONY: build
build: ## Build static binaries
	$(FIPS) go build -trimpath ./...

# The packages an editor's WebAssembly runs: the phases, and what they
# import. None may need what WebAssembly lacks.
WASM_PKGS := ./format ./expr ./compile ./plan ./problems ./backend

.PHONY: wasm
wasm: ## Build the packages editors run as WebAssembly, for WASI and for browsers
	GOOS=wasip1 GOARCH=wasm go build $(WASM_PKGS)
	GOOS=js GOARCH=wasm go build $(WASM_PKGS)
