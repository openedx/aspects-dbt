Aspects dbt
===========

Purpose
*******

This repository hosts the dbt project for Open edX `Aspects`_. It contains sql files
and configuration that control the `ClickHouse`_ reporting schema, data
transformations, tests, and documentation that drive Aspects reports. This project
is still in its infancy and will be growing with documentation and examples as we
approach the Aspects v1 launch.

A dbt docs site with the details of this project, built off the main branch is located here: https://openedx.github.io/aspects-dbt/

.. _ClickHouse: https://clickhouse.com
.. _Aspects: https://docs.openedx.org/projects/openedx-aspects/en/latest/index.html


Getting Help
************

Documentation
=============
Model naming pattern:

* ``dim_`` - Table/view/dict of attributes pertaining to a noun (actor, course, etc)
* ``fact_`` - Table/view/dict of events or qualitative data

Installation
************

Python requirements are managed with `uv <https://docs.astral.sh/uv/>`_.

1. ``make requirements`` installs dbt and the other required Python packages into ``.venv``, then runs ``dbt deps`` to install the dbt packages defined in `packages.yml <packages.yml>`_.
2. Run dbt with ``uv run dbt ...``, or activate the environment first with ``source .venv/bin/activate``.

Updating requirements
*********************

* Python requirements are declared in `pyproject.toml <pyproject.toml>`_ and pinned in ``uv.lock``. The Aspects image installs the versions in ``uv.lock``.
* dbt packages are declared as version ranges in `packages.yml <packages.yml>`_ and pinned in ``package-lock.yml``.
* ``make upgrade`` moves both lock files to the newest versions allowed. A weekly GitHub workflow runs it and opens a pull request with the result.
* To add or change a requirement, edit ``pyproject.toml`` or ``packages.yml``, then run ``uv lock`` or ``uv run dbt deps --upgrade``.

Running dbt
***********

``dbt run`` will compile and create the models defined in the "aspects" dbt project. By default, dbt will look in the ``xapi`` schema to find source tables. The ``XAPI_SCHEMA`` environment variable can be used to specify a different schema.

Testing
*******
As of `dbt v1.8 <https://docs.getdbt.com/reference/resource-properties/unit-tests>`, models can now be tested with UNIT tests in addition to the existing DATA tests. Unit tests validate the SQL model logic by building the models using a (known to be good) dataset and comparing the results to a provided 'expected' dataset. This is especially beneficial when updating a model to ensure the output has not changed.

The ``unit_tests.yaml`` file in each model directory contains any tests for the models in that directory.
The ``unit-test-seeds`` directory contains all seed data csv files. There is one file for each base table (event_sink & xapi) and each 'expected' dataset.

``dbt test`` will only run data & generic tests (NOT unit tests). This is the default mode.

``dbt test --selector unit_tests`` will run all unit tests.
These require tables to be seeded first. To do this, add 'unit-test-seeds' to ``seed-paths:`` in ``dbt_project.yml`` and run ``dbt seed --full-refresh && dbt run --full-refresh``.

``dbt test --selector all_tests`` will run all data/generic/unit tests.


CCX problem identifiers
=======================

``dim_problem_results`` and ``dim_problem_responses`` expose ``problem_id`` and
use it in their replacement keys. ``block_id_short`` remains a presentation field.

Existing installations must rebuild these two models and
``dim_subsection_problem_results`` to apply the corrected keys and short IDs.
Results and subsection results require retained ``dim_learner_last_response``
and course metadata; response distributions require retained ``problem_events``
and course metadata. Preserve these sources and validate parallel targets before
switching consumers. A full refresh affects every course in the selected models
and cannot recover events missing from their sources.


Removing old models
******************

dbt does not automatically remove models that have been deleted from this project. As we remove models we will add them to a macro that can be manually run to clean up things which are no longer needed. This can be important to prevent stale materialized views from breaking when schemas change, and to prevent unnecessary inserts writes to tables that aren't used.

If you need a model that has been removed due to custom reporting you should either move that model to the system you use to manage your custom schema (such as your own dbt package) instead of letting the old version remain. This will let you explicitly upgrade it as necessary.

``dbt run-operation remove_deprecated_models`` will drop the relations and ``dbt -d run-operation remove_deprecated_models`` will drop with debug information showing the commands that are run.


Breaking Changes
***************

As of version 7.0.0 this project uses ASPECTS_RAW_XAPI_TABLE as the source for xAPI events for both Ralph and Vector pipelines. If you have previously customized ASPECTS_VECTOR_RAW_XAPI_TABLE in your configuration, you will need to update it to use ASPECTS_RAW_XAPI_TABLE instead.

``fact_video_segments`` and ``fact_video_engagement`` are now views over the new ``fact_video_watch_intervals``, a refreshable materialized view (ClickHouse 24.10 or later). ``fact_video_segments`` has one row per second of each watched interval and ``watch_count`` is always 1: sum it instead of reading it per row. Video events loaded with an emission time older than ``ASPECTS_VIDEO_WATCH_INTERVALS_LOOKBACK`` (default 1 day), such as a replay or backfill, are only paired by the next ``dbt run -s fact_video_watch_intervals``.

The competency models (``dim_learner_most_recent_competency_status``, ``dim_learner_most_recent_competency_course_status``) and the ``taxonomy_type`` column of ``dim_most_recent_taxonomies`` need tutor-contrib-aspects migrations 0043 to 0045 applied before ``dbt run``. Taxonomies dumped before migration 0045 read ``tags`` until they are dumped again with ``dump_data_to_clickhouse --object taxonomy --force``. Adding the ``taxonomy_type`` column changes an existing materialized view, so existing installs need ``dbt run --full-refresh --select dim_most_recent_taxonomies+`` once after upgrading.

The competency criterion models (``dim_most_recent_competency_criteria``, ``dim_learner_most_recent_competency_criterion_status``) need tutor-contrib-aspects migration 0047 applied before ``dbt run``, and openedx-core 1.33.0 or later on the LMS: older versions cannot resolve a criterion's rule, so the criterion sink stays off. The sinks only send rows on save, so existing installs backfill once with ``dump_data_to_clickhouse --object competency_criterion`` and ``dump_data_to_clickhouse --object student_competency_criterion_status``.

More Help
=========

If you're having trouble, we have discussion forums at
https://discuss.openedx.org where you can connect with others in the
community.

Our real-time conversations are on Slack. You can request a `Slack
invitation`_, then join our `community Slack workspace`_.

For anything non-trivial, the best path is to open an issue in this
repository with as many details about the issue you are facing as you
can provide.

https://github.com/openedx/aspects-dbt/issues

For more information about these options, see the `Getting Help`_ page.

.. _Slack invitation: https://openedx.org/slack
.. _community Slack workspace: https://openedx.slack.com/
.. _Getting Help: https://openedx.org/getting-help

License
*******

Please see `LICENSE <LICENSE>`_ for details.

Contributing
************

Contributions are very welcome.
Please read `How To Contribute <https://openedx.org/r/how-to-contribute>`_ for details.

This project is currently accepting all types of contributions, bug fixes,
security fixes, maintenance work, or new features.  However, please make sure
to have a discussion about your new feature idea with the maintainers prior to
beginning development to maximize the chances of your change being accepted.
You can start a conversation by creating a new issue on this repo summarizing
your idea.

Make sure to format the SQL models via `make format` before submitting a pull request.

The Open edX Code of Conduct
****************************

All community members are expected to follow the `Open edX Code of Conduct`_.

.. _Open edX Code of Conduct: https://openedx.org/code-of-conduct/

People
******

The assigned maintainers for this component and other project details may be
found in `Backstage`_. Backstage pulls this data from the ``catalog-info.yaml``
file in this repo.

.. _Backstage: https://open-edx-backstage.herokuapp.com/catalog/default/component/openedx-event-sink-clickhouse

Reporting Security Issues
*************************

Please do not report security issues in public. Please email security@openedx.org.
