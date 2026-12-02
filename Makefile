# ingot — embeddable S3 gateway over the Forge network.
#
# ingot is a standalone module that must be built with the workspace disabled
# (the parent go.work declares a go version above the installed toolchain), so
# every go invocation here forces GOWORK=off.

# Force the workspace off for every recipe (see CLAUDE.md "Build, test, run").
export GOWORK := off

GO ?= go

.DEFAULT_GOAL := build

.PHONY: build test itest itest-group s3compat gen gen-check clean help

## build: compile the daemon binary (-> ./ingot)
build:
	$(GO) build -o ingot ./cmd/ingot

## test: run the test suite, starting Postgres and OpenBao in Docker unless
## INGOT_TEST_DSN and INGOT_TEST_BAO_ADDR name running ones. ARGS go to go test.
test:
	GO="$(GO)" scripts/test.sh $(ARGS)

## itest: run the integration test suite (boots the Forge stack in Docker; ~20 min)
itest:
	$(GO) test -tags itest -v -timeout 30m ./itest

# itest groups. The suite is one Go package, so its tests run serially. Tests
# on the default config share one Forge stack (sharedForgeStack in
# itest/stack_test.go), which the first of them boots; the others boot their
# own (~40s of the runtime below).
# CI runs the groups on separate runners so the wall clock is the slowest
# group rather than the sum (.github/workflows/go-test.yml, job
# `itest-groups`).
#
# ITEST_BIN names the suite's test binary built ahead
# (`go test -c -tags itest ./itest`); the group then runs it from itest/
# rather than compiling the package. CI builds it once for every group (job
# `itest-build`), with the ingot binary the harness mounts
# (INGOT_ITEST_INGOT_BINARY, itest/stack_test.go).
#
# Groups are balanced by measured runtime, not by file or theme. The comments
# are the time each test takes with its stack boot included; rebalance here
# when `go test -tags itest -v` shows one has moved. The first test to run in
# a group also absorbs the runner's image pulls, about 25 seconds.
ifdef ITEST_BIN
itest-list = cd itest && $(abspath $(ITEST_BIN)) -test.list '.*'
else
itest-list = GOWORK=off $(GO) test -tags itest -list '.*' ./itest
endif
GROUP_encryption  := TestForgeEncryption                  # ~2m40
GROUP_conformance := TestForgeVersity                     # 4m08
GROUP_conformance += TestForgeAWSCLI                      # 2m05
GROUP_uploads     := TestForgeMaxSizePart                 # 2m45, needs INGOT_ITEST_BIG
GROUP_uploads     += TestForgeScenarios                   # 1m56
GROUP_uploads     += TestForgeMultipartExpiryShred        # 1m17
GROUP_releases    := TestForgeDeleteReleasesNetworkBlob   # 2m14, waits on piri's removal sweep
GROUP_releases    += TestForgeDeleteBucketReleases        # 1m59
GROUP_releases    += TestForgeObjectCount                 # 0m47
GROUP_auth        := TestForgeAccessKeyExpiry             # 2m24, waits for the key to lapse
GROUP_auth        += TestForgeCopyAuthorization           # 0m46
GROUP_auth        += TestForgeRoutePermissions            # 0m46
GROUP_auth        += TestForgeBucketEncryptionPermissions # 0m46
GROUP_auth        += TestForgeBucketPolicy                # 0m46
GROUP_auth        += TestForgeTenantStatusReachesCachedKeys # 1m09
GROUP_localdisk   := TestForgeCatalogUsage                # 1m23
GROUP_localdisk   += TestForgeLocalBlobBudget             # 1m16
GROUP_localdisk   += TestForgeRebuildAfterLostVolume      # 0m52
GROUP_localdisk   += TestForgeReadAfterCatalogRetention   # 0m51
GROUP_localdisk   += TestForgeReadAfterEviction           # 0m45

# TestForgeS3Compat runs in its own CI job and belongs to no group.
GROUP_CLAIMED := $(GROUP_encryption) $(GROUP_conformance) $(GROUP_uploads) $(GROUP_releases) $(GROUP_auth) $(GROUP_localdisk) TestForgeS3Compat

# `rest` is the complement, so a test added to itest/ runs there rather than
# matching no group and silently never running: BucketEncryption (2m01), and
# CompleteKeepalive, UncachedWrites, DeferredMultipart and NativeProvision at
# ~0m45 each (~5m00 in total); MultipartManyParts skips unless
# INGOT_ITEST_MP_BENCH=1.
GROUP_ALL  = $(filter Test%,$(shell $(itest-list)))
GROUP_rest = $(filter-out $(GROUP_CLAIMED),$(GROUP_ALL))

# Space-to-pipe: make has no join function, so $(space) is the usual way to
# name a literal space for $(subst). $(strip) collapses the runs of whitespace
# the trailing comments above leave behind.
empty :=
space := $(empty) $(empty)
group-regex = ^($(subst $(space),|,$(strip $(GROUP_$(1)))))$$

## itest-group: run one group of the integration suite (GROUP=encryption|conformance|uploads|releases|auth|localdisk|rest)
itest-group:
	@test -n "$(strip $(GROUP))" || { echo "itest-group: set GROUP=encryption|conformance|uploads|releases|auth|localdisk|rest"; exit 2; }
	@test -n "$(strip $(GROUP_$(GROUP)))" || { echo "itest-group: GROUP=$(GROUP) selects no tests (unknown group, or 'go test -list' failed above)"; exit 2; }
ifdef ITEST_BIN
	cd itest && $(abspath $(ITEST_BIN)) -test.v -test.timeout 20m -test.run '$(call group-regex,$(GROUP))'
else
	$(GO) test -tags itest -v -timeout 20m -run '$(call group-regex,$(GROUP))' ./itest
endif

# s3compat knobs (all optional): make s3compat TAGS=tier-1 CONCURRENCY=8 OUT=/tmp/r.html
S3COMPAT_OUT ?= $(CURDIR)/itest/ingot-s3compat.html
S3COMPAT_ENV := INGOT_S3COMPAT=1 INGOT_S3COMPAT_OUT="$(S3COMPAT_OUT)"
ifdef GROUPS
S3COMPAT_ENV += INGOT_S3COMPAT_GROUPS=$(GROUPS)
endif
ifdef TAGS
S3COMPAT_ENV += INGOT_S3COMPAT_TAGS=$(TAGS)
endif
ifdef CONCURRENCY
S3COMPAT_ENV += INGOT_S3COMPAT_CONCURRENCY=$(CONCURRENCY)
endif

## s3compat: run the S3 compatibility corpus against the Forge stack, write the HTML report (Docker; knobs: GROUPS= TAGS= CONCURRENCY= OUT=)
s3compat:
	@rm -f "$(S3COMPAT_OUT)"
	@echo "s3compat: running the corpus (vector failures are expected — the report is the output)"
	-$(S3COMPAT_ENV) $(GO) test -tags itest -v -timeout 30m -run TestForgeS3Compat ./itest
	@test -f "$(S3COMPAT_OUT)" || { echo "s3compat: no report produced — the run failed before writing it"; exit 1; }
	@echo "s3compat: report written to $(S3COMPAT_OUT)"

## gen: regenerate CBOR marshalers (idempotent)
gen:
	$(GO) generate ./...

## gen-check: regenerate, then fail if the committed generated files are stale
gen-check: gen
	@git diff --exit-code -- bucket/cbor_gen.go bucket/cbor_gen_tuple.go || { \
		echo "bucket/cbor_gen*.go is stale; run 'make gen' and commit the result"; \
		exit 1; \
	}

## clean: remove the go build/test cache
clean:
	$(GO) clean -cache -testcache

## help: list available targets
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## //'
