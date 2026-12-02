# snakemake_helpers

This is a toolbox to execute python scripts within a workflow interactively.
This is particularly useful to debug workflows.

When used from a Jupyter notebook, the Snakemake DAG is built in a worker thread
so it does not conflict with the notebook's running event loop.

For rules with wildcards, pass concrete wildcard values:

```python
snakemake = snakemake_interactive(
    "fit_model",
    workdir="../",
    wildcards={"sample": "sample1"},
)
```

Author: Cail Daley and Sacha Guerrini
