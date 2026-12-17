# Test report

Verified locally on Python 3.12.1:

- `python -m pytest -q`: 4 tests passed.
- `python -m compileall -q src dashboard scripts dags tests`: passed.
- `python scripts/run_pipeline.py`: succeeded in approximately 8 seconds on the supplied dataset.
- Repeated batch run: same Silver row counts and latest-batch DLQ counts; truck SCD snapshot retained 120 unique current trucks.
- Streamlit started successfully at `http://localhost:8502` during a smoke check.

The test suite covers the MRI formula, fuel alert thresholds, cost-per-mile calculation, and SQL read-only guard. It does not validate cloud orchestration, streaming, or historical CDC because those source/runtime components are unavailable here.
