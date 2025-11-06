ifneq (,$(wildcard ./.env))
    include .env
    export
endif

# BASE_URL=better-guided-sheepdog.ngrok-free.app
PORT=3000

check-poetry-lock:
	@make poetry.lock && make default

poetry.lock: pyproject.toml
	poetry env use 3.10
	poetry lock
	poetry install
	poetry shell

default:
	@echo "==========================================="
	@echo " No default command to run. "
	@echo " Please specify a target. Available targets:"
	@echo "-------------------------------------------"
	@echo " make run    - Start the application in production mode (no tunnel)"
	@echo " make dev    - Start the application in development mode (starts tunnel)"
	@echo "==========================================="


prod:
	poetry shell
	# uvicorn main:app --host 0.0.0.0 --port $(PORT) --reload
	& wait

dev:
	poetry shell
	uvicorn main:app --host 0.0.0.0 --port $(PORT) --reload

ngrok:
	ngrok http $(PORT) --url=$(BASE_URL)

redis:
	docker-compose up

.PHONY: prod dev