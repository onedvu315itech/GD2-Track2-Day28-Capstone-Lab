PYTHON ?= python

.PHONY: models up stop status verify test

models:
	$(PYTHON) scripts/download-model.py

up:
	$(PYTHON) scripts/init-env.py
	docker compose up -d
	$(PYTHON) scripts/wait-ready.py
	$(PYTHON) scripts/bootstrap-litellm.py

stop:
	docker compose stop

status:
	docker compose ps

verify:
	$(PYTHON) scripts/verify-checkpoint.py --checkpoint 1

test:
	$(PYTHON) -m unittest discover -s tests -p "test_cp1_*.py"
