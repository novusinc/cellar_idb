# The gate, as in cellar's: run `make check` before a pull request.
#
#   make check       format, analyze, the VM tests, the browser tests
#   make test        the VM tests (memory, SQLite, kill tests, fixtures)
#   make test-web    real IndexedDB and OPFS in Chrome

DART ?= fvm dart

.PHONY: check format analyze test test-web

check: format analyze test test-web

format:
	$(DART) format --output=none --set-exit-if-changed .

analyze:
	$(DART) analyze --fatal-infos

test:
	$(DART) test -p vm

test-web:
	$(DART) test -p chrome test/platform/web --concurrency=1
