import inspect
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import snakemake

from snakemake.api import (
    DAGSettings,
    OutputSettings,
    ResourceSettings,
    SnakemakeApi,
    StorageSettings,
)
from snakemake_interface_executor_plugins.utils import TargetSpec


def _get_job(target, snakefile, cores, wildcards=None):
    with SnakemakeApi(
        OutputSettings(
            verbose=False,
            show_failed_logs=True,
        ),
    ) as snakemake_api:
        workflow_api = snakemake_api.workflow(
            storage_settings=StorageSettings(),
            resource_settings=ResourceSettings(cores, max_threads=cores),
            snakefile=Path(snakefile),
        )
        if wildcards is None:
            dag_settings = DAGSettings(targets=[target])
        else:
            dag_settings = DAGSettings(
                target_jobs=[TargetSpec(target, wildcards)]
            )
        dag_api = workflow_api.dag(dag_settings)
        dag_api.summary()

        # Go on by calling methods of the dag api.

        # snakemake.logging.logger.setup_logfile()

    return workflow_api._workflow.persistence.dag.targetjobs.pop()


def get_job(target, workdir, snakefile, wildcards=None, **config_kwargs):
    startdir = os.getcwd()
    try:
        os.chdir(workdir)
        cores = int(os.getenv("SLURM_CPUS_ON_NODE", "1"))
        with ThreadPoolExecutor(max_workers=1) as executor:
            return executor.submit(
                _get_job, target, snakefile, cores, wildcards
            ).result()
    except Exception:
        os.chdir(startdir)
        raise


def get_jupyter_preamble(
    target,
    workdir="./",
    snakefile="workflow/Snakefile",
    wildcards=None,
    **config_kwargs,
):
    job = get_job(target, workdir, snakefile, wildcards, **config_kwargs)
    scriptdir = os.path.join(workdir, "workflow/scripts")
    notebook_class = snakemake.notebook.PythonJupyterNotebook
    notebook_kwargs = {}
    if "runtime_paths" in inspect.signature(notebook_class).parameters:
        notebook_kwargs["runtime_paths"] = []

    notebook = notebook_class(
        snakemake.sourcecache.GenericSourceFile(
            os.path.join("file://" + scriptdir, "foo.ipynb")
        ),
        None,
        "foo",
        scriptdir,
        job.input,
        job.output,
        job.params,
        job.wildcards,
        int(os.getenv("SLURM_CPUS_ON_NODE", "1")),
        job.resources,
        job.log,
        job.rule.workflow.config,
        job.rule.name,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        True,
        None,
        None,
        False,
        **notebook_kwargs,
    )
    return notebook.get_preamble()


def snakemake_interactive(
    f, workdir="../../", snakefile="workflow/Snakefile", wildcards=None, **config
):
    preamble = get_jupyter_preamble(f, workdir, snakefile, wildcards, **config)

    d = {}
    exec(preamble, d)
    snakemake = d["snakemake"]

    input, output = snakemake.input, snakemake.output
    config, params = snakemake.config, snakemake.params

    return snakemake
