.PHONY: requirements upgrade format coverage unit-tests

requirements: ## Install the pinned Python requirements and dbt packages
	uv sync --locked
	uv run dbt deps

upgrade: ## Move uv.lock and package-lock.yml to the newest versions allowed
	uv lock --upgrade
	uv run dbt deps --upgrade

format:
	uv run sqlfmt models macros

coverage:
	uv run dbt-coverage compute doc --cov-fail-under 1.0

unit-tests:
	mv unit-test-seeds ci-seeds
	uv run dbt seed --full-refresh --exclude event_sink
	uv run dbt run --full-refresh --selector all_tests
	uv run dbt test --selector all_tests
	mv ci-seeds unit-test-seeds
