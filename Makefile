PYTHON ?= python
CP ?= 6

.PHONY: models up stop status verify test test-unit

models:
	$(PYTHON) scripts/download-model.py

up:
	$(PYTHON) scripts/init-env.py
	$(PYTHON) scripts/generate-data.py
	docker image inspect python:3.12-slim >/dev/null 2>&1 || docker pull python:3.12-slim
	docker compose up -d --build
	$(PYTHON) scripts/wait-ready.py
	$(PYTHON) scripts/bootstrap-litellm.py
	$(PYTHON) scripts/seed-db.py
	$(PYTHON) scripts/bootstrap-data.py

stop:
	docker compose stop

status:
	docker compose ps

verify:
	$(PYTHON) scripts/verify-checkpoint.py --checkpoint $(CP)

test:
	$(PYTHON) scripts/run-acceptance.py

test-unit:
	$(PYTHON) -m unittest discover -s tests -p "test_cp*.py"
