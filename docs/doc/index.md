# DPR processors (rs-dpr-service)

Running the **DPR processors** (Data PRocessors) is the main purpose of RS-Python. The DPR processors are the
re-engineered Sentinel-1, Sentinel-2 and Sentinel-3 processors, written in Python by the
[EOPF](https://eopf.copernicus.eu/) (Earth Observation Processing Framework) project of ESA, on top of the
[EOPF Core Python Modules (CPM)](https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/index.html)
([source code](https://gitlab.eopf.copernicus.eu/cpm/eopf-cpm)). They generate products in the
[Zarr](https://zarr.dev/) format (see the [EOPF sample notebooks](https://github.com/EOPF-Sample-Service/eopf-sample-notebooks)).
They are not part of RS-Python: RS-Python embeds them into Docker images and runs them on its
[Dask](https://www.dask.org/) clusters.

**rs-dpr-service** is the web service that runs the DPR processors. It is not part of the
[rs-server](https://github.com/RS-PYTHON/rs-server) repository because it must use the same Python and Dask
versions as the processors, which are different from those of rs-server: isolating the processing in a dedicated
service avoids library conflicts and Python version incompatibilities.

| | |
|---|---|
| Source code | <https://github.com/RS-PYTHON/rs-dpr-service> |
| Swagger page | [Processing service](https://rspy.ops.rs-python.eu/docs#/Processing%20service) on the reference platform |
| Python API documentation | `rs_dpr_service` module of the [Python API documentation](https://github.com/RS-PYTHON/rs-documentation/blob/develop/docs/developers/python-api.md) |
| Task tables | [config](https://github.com/RS-PYTHON/rs-dpr-service/tree/develop/config) folder |
| Helm chart | [rs-dpr-service chart](https://github.com/RS-PYTHON/rs-helm/blob/develop/charts/rs-dpr-service/README.md) |

## Endpoints

rs-dpr-service follows the [OGC API - Processes](https://ogcapi.ogc.org/processes/) standard, with
[pygeoapi](https://pygeoapi.io/), one process per processor:

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/dpr/processes` | List the processes: `s1_l0`, `s3_l0`, `s1_ard`, `s3_l1olci`, `s3_l2olci`, `mockup` (a mockup processor for the tests) and `conv_safe_zarr` (conversion of legacy SAFE products to Zarr). |
| `GET` | `/dpr/processes/{processor}` | Get the [task table](https://github.com/RS-PYTHON/rs-client-libraries/blob/develop/docs/doc/flows/tasktable-payload.md) of a processor. |
| `POST` | `/dpr/processes/{processor}/execution` | Run a processor. The request body contains the S3 location of the payload file and of its configuration files, the S3 folder for the processor reports, and the Dask cluster to use (Dask Gateway address and token, cluster label or instance). Returns the job identifier. |
| `GET` | `/dpr/jobs`, `/dpr/jobs/{job_id}` | List the jobs, get the status and progress of a job. |
| `GET` | `/dpr/jobs/{job_id}/logs` | Stream the logs of a job ([server-sent events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events)). |
| `DELETE` | `/dpr/jobs/{job_id}` | Cancel a job, see [Cancel a DPR run](cancel-dpr-run.md). |

In practice, these endpoints are called by the generic processing flow `process-generic` of the
[rs-client-libraries](https://github.com/RS-PYTHON/rs-client-libraries/blob/develop/docs/doc/advanced/customise-dpr-flow.md),
that computes the payload file from the task table and the flow parameters. Calling them directly is mainly useful
to follow or cancel a job.

If Dask Gateway returns a server error while starting a processor, the job is marked as failed and its status
message contains the error details.

## How a processor is run

![DPR processing sequence](../images/dask-eopf-logging-prefect.svg)

EOPF payload validation runs in the worker before processing. DPR restores the worker's
existing root logging handlers and level afterward, including when validation fails,
so EOPF CLI logging configuration cannot permanently disable Dask log forwarding.
Validation itself uses EOPF's console logging; processing logs resume forwarding after validation.

Two kinds of Docker images are involved:

| Image | Content | Role |
|---|---|---|
| `rs-dpr-service_py<python>-<dask>` | The web service. | Receives the requests, connects to the Dask cluster as a client, submits the processor run, stores the jobs in a PostgreSQL database, streams the logs. |
| `dask/<processor>/k8s` | The DPR processor, EOPF CPM and their dependencies, plus the `rs_dpr_service` code sent to the workers. | The scheduler and workers of the Dask cluster of the processor, created through Dask Gateway (see [Dask images](https://github.com/RS-PYTHON/rs-workflow-env/blob/develop/docs/dask_images.md)). |

```mermaid
flowchart LR
    flow["Prefect flow<br/>process-generic"]
    gateway["Envoy Gateway"]
    dpr["rs-dpr-service pod<br/>(Dask client)"]
    subgraph cluster["Dask cluster of the processor"]
        scheduler["Dask scheduler"]
        main["Dask worker:<br/>EOPF main code<br/>(eopf trigger, its own Dask client)"]
        workers["Dask workers:<br/>processing unit tasks"]
    end
    s3[("Object storage")]
    flow -- "POST /dpr/processes/{processor}/execution" --> gateway --> dpr
    dpr -- "1. submit one task" --> scheduler --> main
    main -- "2. submit the processing tasks" --> scheduler
    scheduler --> workers
    workers -- "read inputs, write outputs" --> s3
```

1. rs-dpr-service connects to the Dask cluster of the processor and submits a single task, that runs the EOPF
   triggering command (`eopf trigger` with the payload file) in a sub-process of a Dask worker, and forwards its
   logs. Before running the command, this task prepares the payload file (see [Payload file](#payload-file)).
2. EOPF reads the payload file and runs the processing units of the processor: it submits their tasks to the same
   Dask cluster, that distributes them on its workers. The workers read the inputs and write the outputs directly
   in the object storage.

In a typical Dask architecture, the main code that submits the tasks runs on the client side, i.e. in the
rs-dpr-service pod. Here it runs on a worker of the Dask cluster, because the EOPF main code needs too many resources
(memory, processor dependencies) to run in the web service.

The task that runs the EOPF main code only waits for its sub-process, so it calls the Dask
[`secede()`](https://distributed.dask.org/en/stable/task-launch.html) function at its start: it leaves the thread pool
of the worker, and all the threads of the worker stay available for the processing tasks. Otherwise, as many
concurrent jobs as threads in the cluster would hold all the threads, and wait forever for their processing tasks.

The cancellation of a job sets a Dask event that makes the worker kill the EOPF sub-process.

### Execution in a Kubernetes Job

When `DPR_PROCESSING_IN_KUBERNETES_JOB` is true (default outside the local mode), rs-dpr-service no longer submits
the EOPF main code to a Dask worker: it creates one Kubernetes Job per execution, that runs the
[standalone driver](#experimental-standalone-driver) and connects to the Dask cluster of the processor as a client.
The SAFE to Zarr conversion and the local mode (`RSPY_LOCAL_MODE` or local Dask cluster) keep the Dask task path.

```mermaid
flowchart LR
    dpr["rs-dpr-service pod"]
    job["Job pod: eopf_runner<br/>(EOPF main code, Dask client)"]
    subgraph cluster["Dask cluster of the processor"]
        scheduler["Dask scheduler"]
        workers["Dask workers"]
    end
    dpr -- "1. create Job + token secret" --> job
    dpr -. "2. Job status, Pod logs" .-> job
    job -- "3. processing tasks" --> scheduler --> workers
```

1. rs-dpr-service looks up the Dask cluster through Dask Gateway, without connecting to it, and uses its `image`
   option as the Job image: the driver and the workers always have the same EOPF, processor, Python and Dask versions.
2. It builds the Job from the `template` of `config/processing_job.yaml` (or of the file given by
   `DPR_PROCESSING_JOB_CONFIG`). The request values are set in the parsed manifest, never substituted in the YAML
   text. The container resources come from the `resources` entry of the processor (`s3l0`, `s1l0`, `mockup`...,
   see `get_processor_name`), or from the template.
3. The JupyterHub token of the request goes in a Secret created for the Job and owned by it, so that Kubernetes
   deletes it with the Job. The S3 credentials come from the existing Secret named by `DPR_PROCESSING_JOB_S3_SECRET`.
4. rs-dpr-service polls the Job status every `DPR_PROCESSING_JOB_POLL_SECONDS` seconds (default 5) and relays the
   Pod logs to the job logs. It reports an explicit error for an OOM-killed driver or an image pull error.
5. The cancellation (`DELETE /dpr/jobs/{job_id}`) deletes the Job: the runner receives SIGTERM and stops EOPF.

| Environment variable | Default | Description |
|---|---|---|
| `DPR_PROCESSING_IN_KUBERNETES_JOB` | `true`, `false` in local mode | Run the processors in Kubernetes Jobs. |
| `DPR_PROCESSING_JOB_NAMESPACE` | `processing` | Namespace of the Jobs. |
| `DPR_PROCESSING_JOB_S3_SECRET` | (required) | Secret with the `S3_ACCESSKEY` and `S3_SECRETKEY` keys. |
| `DPR_PROCESSING_JOB_CONFIG` | `config/processing_job.yaml` | Job template and resources by processor. |
| `DPR_PROCESSING_JOB_POLL_SECONDS` | `5` | Job status polling period. |

The service account of rs-dpr-service needs, in the Job namespace: `create` and `delete` on `jobs`, `get` on
`jobs/status`, `create`, `patch` and `delete` on `secrets`, `list` on `pods` and `get` on `pods/log`. The
rs-dpr-service Helm chart creates them with `processingJob.enabled` (default `true`).

### Experimental standalone driver

The experimental `rs_dpr_service.runner.eopf_runner` module prepares the payload and starts EOPF outside a Dask
worker. The rs-workflow-env Dask base image build includes it in both `k8s` and `local` images; these base images
and their derived processor images must be rebuilt before use. rs-dpr-service runs it in Kubernetes Jobs (see
[Execution in a Kubernetes Job](#execution-in-a-kubernetes-job)). Its entry point is:

```shell
python -m rs_dpr_service.runner.eopf_runner
```

The Job must supply these non-empty environment variables:

- `JOB_ID`, `PROCESSOR_NAME`;
- `S3_CONFIG_DIR`, `PAYLOAD_SUBPATH`, `S3_REPORT_DIR`: configuration directory, payload path relative to it, and
  report destination;
- `S3_ACCESSKEY`, `S3_SECRETKEY`, `S3_ENDPOINT`, `S3_REGION`: access to the configuration and report storage;
- `DASK_GATEWAY_ADDRESS`, `DASK_CLUSTER_INSTANCE`, `DASK_CLUSTER_LABEL`;
- `JUPYTERHUB_API_TOKEN`, or `LOCAL_DASK_USERNAME` and `LOCAL_DASK_PASSWORD` when `RSPY_LOCAL_MODE` is enabled.

Supply credentials through a secret, not through the container command or image. Optional `TRACEPARENT`,
`TRACESTATE`, `TEMPO_ENDPOINT` and other OpenTelemetry environment variables propagate tracing. The payload must
contain its actual product storage options, not the masked version displayed in a Prefect artifact. The runner
reports masked credentials as an error instead of assuming all products use the configuration bucket's credentials.
It forwards SIGTERM to EOPF, forwards EOPF output to the Pod logs, and reports a nonzero exit on failure or
cancellation. For a local configuration directory, the runner modifies the payload in place.

The manual prototype in `rs_dpr_service/dask/test_job.yaml` invokes this module directly. It uses the Pod UID
as `JOB_ID` and includes it in the S3 report destination to keep execution reports separate. Before deploying,
check the processor image tag, existing Dask cluster instance, configuration location and Kubernetes secret.
The secret must supply `S3_ACCESSKEY`, `S3_SECRETKEY` and `JUPYTERHUB_API_TOKEN`.
Unlike the old inline prototype, this Job does not replace masked product credentials: the payload stored in S3
must be the original, unmasked payload. Never commit that credential-bearing payload.

```shell
kubectl create -f rs_dpr_service/dask/test_job.yaml
kubectl logs -n processing -f job/test-job
kubectl wait -n processing --for=condition=complete job/test-job --timeout=30m
```

The runner downloads the configuration, prepares credentials and the Dask context, launches EOPF and uploads
reports. The Job's success/failure reflects the runner exit status; it does not create an OGC job record.
For a subsequent execution, delete the previous Job only after it has finished, then create it again.
Check `kubectl describe job -n processing test-job` and Pod logs if the completion wait times out.

The base image build copies the runner plus `utils/settings.py`, `utils/logging.py` and
`utils/init_opentelemetry.py`, preserving the `rs_dpr_service` package layout. This reuses the service helpers
without installing the service and its database dependencies. `runner/runner_requirements.txt` lists the runtime
dependencies, including FastAPI and the instrumentation modules imported by the shared OpenTelemetry helper.
EOPF, the processor and `opentelemetry-instrumentation-eopf` remain supplied by the derived processor image;
Python, Dask and Gateway versions remain controlled by the image build. Do not install the full service wheel
in the processor image: its dependency constraints can replace the processor's Python/Dask environment.

### Payload file

The payload files follow the format of EOPF CPM v3. Before triggering the processor, the Dask worker:

- writes the Dask cluster to use in the `context_managers` section of the payload, with the
  `eopf.dask_utils.dask_context_manager.DaskContext` context manager (Dask Gateway address, cluster instance and
  authentication),
- exports the S3 credentials of the input products (`storage_options` of their `reader_params`) as environment
  variables for the processor: `S3_KEY`, `S3_SECRET`, `S3_URL`, `S3_REGION`, and `S3_SECRETS_JSON_BASE64` that
  defines the `s3input` alias. All the input products must use the same credentials,
- checks that the processor can access its products, so that an access problem stops the job before the processing
  instead of after it. The checks run on the Dask worker, where the processor runs: they see the disks mounted on the
  worker and the files of its image (e.g. `/opt/dask-l0/s3_adf_l0cfg.json` of the L0 processors). The environment
  variables of the paths are expanded and all the problems found are reported together:
    - on S3, with the credentials and the endpoint given to the processor in the payload (`storage_options` of each
      product, else the S3 credentials of the worker). For each input and ADF, the worker reads the metadata of the
      first object of its folder, else of the object of its path: the job fails if the bucket doesn't exist, if
      there is no object, or if it can't be read. If the objects can't be listed, the processor can only read a
      file or a Zarr product: the worker reads the object of the path, else the metadata of the Zarr product
      (`zarr.json`, `.zgroup` or `.zmetadata`). For each output and for the `temporary__folder`, it starts a
      multipart upload of `<path>/.rspy-write-check`, which needs the same permission as writing an object, then
      aborts it: no object is written. If it can't be aborted, only a warning is logged,
    - on the disks: the inputs and ADFs must exist and be readable (and their content listable, for a folder). The
      outputs, the `temporary__folder`, the `temporary__folder_local` and the `temporary_path` of the steps must be
      writable: the path itself if it is an existing folder, else its closest existing parent folder, where the
      processor creates it,
    - the other paths, such as the URLs with secrets of the DEM, are not checked,
- validates the payload file with the EOPF `validate-payload` command (`preflight` level), if the EOPF version is
  3.1.0rc1 or later. An invalid payload stops the job before the processing starts.

## SAFE to Zarr conversion

The `conv_safe_zarr` process converts a legacy SAFE product to Zarr with the EOPF `convert` function, on the
`cpm3` Dask cluster (CPM 3.1.0rc4, with the SAFE reader of eopf-safe 1.0.0rc1). The conversion runs in a subprocess of a Dask worker
([safe_to_zarr.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/safe_to_zarr.py)): the
SAFE product is downloaded to the worker, converted locally, then the Zarr product is uploaded to the bucket.

### Sentinel-1 SLC products: S1 ARD format

!!! warning "Not compatible with CPM 3.0.0"

    The Sentinel-1 IW and EW SLC products are **not** written in the CPM 3.0.0 format, but in the format expected by
    the S1 ARD processor. These products are NOT compatible with the CPM 3.0.0 Sentinel-1 SLC model.

The S1 ARD processor (s1-ard 1.2.0) runs with CPM 3.1.0rc4, and checks that its SLC inputs have the layout written
by the Sentinel-1 SLC conversion of CPM 2.x: one sub-product per burst **and per polarization**
(e.g. `S01SIWSLC_..._VH_IW1_132825`), with a flat `other_metadata`, a `sar:polarization` STAC property, a
`processing_history` indexed by product level, and `line`/`pixel` coordinates.

Since CPM 3.0.0, the conversion joins both polarizations of each burst along a `polarization` dimension
([CPM issue #1042](https://gitlab.eopf.copernicus.eu/cpm/eopf-cpm/-/issues/1042)), splits `other_metadata` by
polarization, and drops several annotation attributes. Its processing history is also broken: it only contains an
`Unknown` entry, dated 1970, because the CPM parser tests the XML attributes with `"name" in node`, which looks for
child elements with lxml. So S1 ARD rejects the SLC products converted by CPM 3.0.0, for example with
`KeyError: 'Level-1 Intermediate SLC Product'`. Since CPM 3.1, the SAFE reader is in eopf-safe: eopf-safe 1.0.0rc1
still joins both polarizations of each burst, so the transformation below is still needed.

For the Sentinel-1 IW and EW SLC products, the conversion therefore transforms the product read by CPM 3.0.0 before
writing it, without copying the measurement data
([s1_slc_s1ard_format.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/s1_slc_s1ard_format.py)):

- each burst is split into one burst per polarization,
- `other_metadata` is rebuilt from the SAFE annotation files, like CPM 2.x,
- `processing_history` is rebuilt from the SAFE manifest,
- the `sar:polarization` STAC property, the `conditions/burst_info` group and the `line`/`pixel` coordinates of the
  measurements, geolocation grid, calibration and noise groups are added,
- the noise LUTs are read from the SAFE noise files, like CPM 2.x.

CPM 3.0.0 also mixes up the polarizations of the data: with
`S1A_IW_SLC__1SDV_20260421T234638_20260421T234646_064184_08142A_7054`, its `VV` label contains the VH pixels and noise
LUTs (and conversely), and both polarizations have the same `image_number`. So the polarization of the measurements of
each burst is found by comparing a small window of pixels with the measurement TIFF file of each polarization (a
warning is logged when the CPM labels are wrong), and the image number is read from the annotation file.

With the IW1 swath of this real product, the result is identical to the conversion by CPM 2.8.1 (including the
measurement pixels), except for the image number fixed above and the metadata specific to CPM 3.0.0 (e.g. its
processing history entry). The whole product passes the input checks of the S1 ARD processor.

The converted product is identified by these STAC properties, at its root and in each burst, so they are also in its
catalog item:

| Property | Value |
|---|---|
| `rspy:product_format` | `s1ard-1.2.0` |
| `rspy:product_format_cpm_compatible` | `3.0.0rc4` |
| `rspy:product_format_cpm_incompatible` | `3.0.0` |
| `rspy:product_format_cpm_issue` | <https://gitlab.eopf.copernicus.eu/cpm/eopf-cpm/-/issues/1042> |
| `rspy:product_format_description` | Explanation of the incompatibility |

The conversion result also contains a `warning` with this explanation, which is written in the flow logs.

The other annotation files of CPM 2.x that S1 ARD doesn't use (`other_metadata_rfi`) are not rebuilt.

## Task tables

The task tables of the [config](https://github.com/RS-PYTHON/rs-dpr-service/tree/develop/config) folder follow the
EOPF CPM v3 format: their `io` section is split into `input`, `adfs` and `output` lists, each product defining its
`engine` (e.g. `cpm_zarr`, `cpm_safe`) and its `reader_params` or `writer_params`. They are all validated by the CI
against the JSON schema [schemas/TaskTable.schema.json](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/schemas/TaskTable.schema.json),
referenced by their `$schema` property.

## Deployment

A Dask client must use the same Python and Dask versions as the Dask cluster it connects to. As the processors don't
all use the same versions, rs-dpr-service is built and deployed once per Python and Dask version
(`rs-dpr-service-py-<python>-dask-<dask>` applications of
[rs-server-deployment](https://github.com/RS-PYTHON/rs-server-deployment/blob/develop/README.md)). Each instance serves
the `/dpr/processes/<processor>` routes of the processors that use its versions, and the Envoy Gateway routes the
requests to the right instance. The list of the Python and Dask versions used is given in the
[dask-cluster-versions.yml](https://github.com/RS-PYTHON/rs-workflow-env/blob/develop/docker/scripts/dask-cluster-versions.yml)
file of rs-workflow-env.

## Experimental configurations

For tests and debugging, the request body can contain an `experimental_config` section (see
[settings.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/utils/settings.py)):

- `local_cluster`: run the processor with a Dask `LocalCluster` created by EOPF inside a single worker of the Dask
  cluster (or, in local mode, inside the `ghcr.io/rs-python/dask/<processor>/localcluster` container, which contains
  both rs-dpr-service and the processor and allows to put breakpoints in the EOPF and processor code). By default,
  the `LocalCluster` has one worker per CPU, with 10 GiB of memory and a single thread per worker. It can also be
  enabled for all the jobs with the `DPR_LOCAL_CLUSTER=true` environment variable of rs-dpr-service,
- `local_files`: with a `LocalCluster`, download the inputs from the object storage to a local folder, run the
  processor on the local files, then upload the outputs.

## Integrate a new processor

See [DPR processor integration](processor-integration.md).
