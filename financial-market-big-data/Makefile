# Convenience wrapper for macOS/Linux. Every target is implemented in dev.py, which also runs on Windows
# without make:  py -3.11 dev.py <target>   (see README.md).
# Pass RATE for replays: make replay RATE=2000  (or RATE=2000 make replay).
PYTHON ?= $(shell command -v python3.11 || command -v python3)
TARGETS = help setup env data images up down reset replay replay-sample company batch clean-streaming test test-spark \
          experiments recovery report acceptance live live-stop

.PHONY: $(TARGETS)
$(TARGETS):
	@$(PYTHON) dev.py $@
