.ONESHELL:

# Docker test platform
OS_TARGET=rocky-8

# shell
SHELL=/bin/bash

.PHONY: epmt-build compile build lint \
	install-py3-conda install-deps python-dist \
	clean-extra clean-all clean distclean dockerclean \
	check check-epmt-check check-integration-tests check-unittests

# general
epmt-build compile build:
	@echo "(epmt-build compile build) whoami: $(shell whoami)"
	cd src/epmt
	python3 -O -bb -m py_compile *.py orm/*.py orm/*/*.py test/*.py

lint:
	@echo "(lint) whoami: $(shell whoami)"
	python3 -m pylint --rcfile pylintrc src/epmt

# virtual environment options
install-py3-conda:
	set -e
	conda env create --file environment.yaml
	conda run --name epmt python -m pip install -e src/

install-deps:
	@echo "(install-deps) whoami: $(shell whoami)"
	set -e ; \
	pip3 install --upgrade pip ; \
	pip3 install -r requirements.txt.py3 ;

# Build tools must already be installed; packaging never downloads or compiles papiex.
python-dist:
	set -e
	cp README.md src/README.md
	@echo "(python-dist) whoami: $(shell whoami)"
	@echo "**********************************************************"
	@echo "********** python3 -m build --sdist **********************"
	@echo "**********************************************************"	
	cd src
	python3 -m build --sdist --no-isolation
	chmod a+r dist/*

# ----------- CLEANING ---------- #
clean-extra: clean-all
	@echo "(clean-extra) whoami: $(shell whoami)"

clean-all: clean distclean dockerclean 
	@echo "(clean-all) whoami: $(shell whoami)"

clean:
	@echo "(clean) whoami: $(shell whoami)"
	- find . -type f \( -name "core" -or -name "*~" -or -name "*.pyc" -or -name "epmt.log" \) -exec rm -f {} \;
	- rm -rf __pycache__ build .venv374

distclean:
	@echo "(distclean) whoami: $(shell whoami)"
	- rm -f settings.py src/dist/*
	- rm -rf epmtdocs/site 

dockerclean:
	@echo "(dockerclean) whoami: $(shell whoami)"
	- docker image rm --force \
	$(OS_TARGET)-epmt-test

# ----------- \end CLEANING ---------- #


# ----------- CHECKING/TESTING ---------- #
check: check-epmt-check check-integration-tests check-unittests
	@echo "(check) whoami: $(shell whoami)"

check-epmt-check:
	@echo "(check-epmt-check) whoami: $(shell whoami)"
	epmt -vv check

check-integration-tests:
	@echo "(check-integration-tests) whoami: $(shell whoami)"
	TZ=UTC python3 -m pytest -x -vv src/epmt/test/integration/test_integration_*.py

check-unittests:
	@echo "(check-unittests) whoami: $(shell whoami)"
	epmt -vv unittest
