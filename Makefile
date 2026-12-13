# Cross-platform Makefile: works with GNU make on Windows (cmd.exe or Git bash),
# macOS and Linux. CI runs it on Windows under both shells.
#
# Portability rules used below:
#   * Every tool runs as `<venv python> -m <module>`, never as a console script,
#     because the venv's executables live in .venv/Scripts on Windows but
#     .venv/bin elsewhere.
#   * On Windows, make may run recipes through cmd.exe (which rejects unquoted
#     forward-slash paths) or through Git's bash (which strips backslashes).
#     A quoted forward-slash path works in both.
#   * No Unix-only commands (rm, grep, awk): file and text work is done in
#     Python, via scripts/dev.py.

ifeq ($(OS),Windows_NT)
    SYSTEM_PYTHON ?= python
    VENV_PYTHON := ".venv/Scripts/python.exe"
else
    SYSTEM_PYTHON ?= python3
    VENV_PYTHON := .venv/bin/python
endif

PIPELINE := $(VENV_PYTHON) -m mobility_pipeline.cli
# `make clean YES=1` skips the confirmation (used by CI).
CLEAN_FLAGS := $(if $(YES),--yes,)

.PHONY: help install check-sources poll poll-bixi poll-stm refresh-gtfs landing test lint \
        typecheck format clean clean-venv

help:               ## list targets
	@$(SYSTEM_PYTHON) scripts/dev.py help Makefile

install:            ## create a virtualenv, install the project and git hooks
	$(SYSTEM_PYTHON) scripts/dev.py check-python
	$(SYSTEM_PYTHON) -m venv .venv
	$(VENV_PYTHON) -m pip install --upgrade pip
	$(VENV_PYTHON) -m pip install -e ".[dev]"
	$(VENV_PYTHON) -m pre_commit install

check-sources:      ## confirm the live feeds answer, and show their freshness
	$(PIPELINE) check-sources

poll:               ## poll every source once and record a heartbeat (what CI runs)
	$(PIPELINE) poll all

poll-bixi:          ## poll BIXI once into data/landing
	$(PIPELINE) poll bixi

poll-stm:           ## poll STM realtime once (needs STM_API_KEY in .env)
	$(PIPELINE) poll stm

refresh-gtfs:       ## download STM's static schedule if it changed (~72 MB)
	$(PIPELINE) refresh-gtfs

landing:            ## count landed events per source, entity and day
	$(PIPELINE) landing-summary

test:               ## tests with coverage gate (no network)
	$(VENV_PYTHON) -m pytest --cov --cov-report=term-missing

lint:               ## lint and format check
	$(VENV_PYTHON) -m ruff check .
	$(VENV_PYTHON) -m ruff format --check .

typecheck:          ## mypy strict
	$(VENV_PYTHON) -m mypy

format:             ## auto-format and auto-fix lint
	$(VENV_PYTHON) -m ruff format .
	$(VENV_PYTHON) -m ruff check --fix .

clean:              ## delete local data (asks first: live data is not re-downloadable)
	$(SYSTEM_PYTHON) scripts/dev.py clean $(CLEAN_FLAGS)

clean-venv:         ## delete the virtualenv (e.g. to switch Python version)
	$(SYSTEM_PYTHON) scripts/dev.py clean-venv
