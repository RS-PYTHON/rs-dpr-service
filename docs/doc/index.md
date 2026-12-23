# DPR processors (rs-dpr-service)

Running the **DPR processors** (Data PRocessors) is the main purpose of RS-Python. The DPR processors are the
re-engineered Sentinel-1, Sentinel-2 and Sentinel-3 processors, written in Python by the
[EOPF](https://eof.esa.int/eopf/) (Earth Observation Processing Framework) project of ESA, on top of the
[EOPF Core Python Modules (CPM)](https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/index.html)
([source code](https://gitlab.eopf.copernicus.eu/cpm/eopf-cpm)). They generate products in the
[Zarr](https://zarr.dev/) format (see the [EOPF sample notebooks](https://github.com/EOPF-Sample-Service/eopf-sample-notebooks)).
They are not part of RS-Python: RS-Python embeds them into Docker images and runs them on its
[Dask](https://www.dask.org/) clusters.

**rs-dpr-service** is the web service that runs the DPR processors. It is not part of the
[rs-server](https://github.com/RS-PYTHON/rs-server) repository. The service orchestrates dedicated Kubernetes Jobs;
the processor environment lives in the selected Dask image, not in the API Pod. Dynamic tasktable retrieval still
uses a service-side Dask client and therefore requires compatible Python/Dask versions with its target workers.

See [DPR execution: Kubernetes Jobs and Dask](https://github.com/RS-PYTHON/rs-documentation/blob/develop/docs/developers/dask-processing.md)
for the system architecture, execution diagrams and remaining limitations.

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

EOPF processors and SAFE to Zarr conversions run in a dedicated Kubernetes Job, in both local and cluster modes.
Dynamic tasktable retrieval and the runner's storage-access preflight still execute short operations on Dask
workers; the processor driver itself no longer occupies a worker.
The former EOPF Dask-task fallback and inline execution in rs-dpr-service have been removed.
`DPR_PROCESSING_IN_KUBERNETES_JOB` is no longer used.

EOPF payload validation runs in the driver before processing. DPR restores the driver's
existing root logging handlers and level afterward, including when validation fails.

Two kinds of Docker images are involved:

| Image | Content | Role |
|---|---|---|
| `rs-dpr-service_py<python>-<dask>` | The web service. | Receives requests, creates and monitors processing Jobs, stores their status in PostgreSQL and streams logs. |
| `dask/<processor>/k8s` | The DPR processor, EOPF CPM and their dependencies, plus the standalone runner. | The driver Job and the Dask scheduler/workers (see [Dask images](https://github.com/RS-PYTHON/rs-workflow-env/blob/develop/docs/dask_images.md)). |

### Execution in a Kubernetes Job

rs-dpr-service creates one Kubernetes Job per EOPF execution, that runs the
[standalone driver](#standalone-driver) and connects to the Dask cluster of the processor as a client.
SAFE to Zarr conversions use the same launcher and template, but run locally in a CPM Job, without submitting
tasks to the Gateway cluster (see [SAFE to Zarr conversion](#safe-to-zarr-conversion)).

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
   option as the Job image: newly started driver Pods and workers use the same configured image. Use immutable image
   tags or digests to ensure they resolve to the same image version.
2. It builds the Job from the `template` of `config/processing_job.yaml` (or of the file given by
   `DPR_PROCESSING_JOB_CONFIG`). The request values are set in the parsed manifest, never substituted in the YAML
   text. The runner container's template defaults are requests of `500m` CPU / `16Gi` memory and limits of
   `1` CPU / `16Gi` memory. The default configuration overrides the memory request and limit to `32Gi`
   for S1L0, S3L1OLCI and S3L2OLCI; other processors and conversions use the template unless explicitly overridden.
   In Helm, a nonempty `processingJob.config` replaces the entire file, including its per-processor overrides.
3. The JupyterHub token of the request, or the local Gateway's basic-auth credentials, goes in a Secret created for
   the Job and owned by it, so that Kubernetes deletes it with the Job. The S3 credentials come from the existing
   Secret named by `DPR_PROCESSING_JOB_S3_SECRET`.
4. rs-dpr-service polls the Job status after a delay of `DPR_PROCESSING_JOB_POLL_SECONDS` seconds (default 5)
   between checks and relays the Pod logs to the job logs; see [Asynchronous Job monitoring](#asynchronous-job-monitoring).
   The stream includes Kubernetes Job creation and the first observed Pod phase, followed by `Running` if observed;
   a short-lived Pod may already have finished at the first poll.
   `Running` is the Kubernetes Pod phase, not a readiness or processor-start guarantee. The runner's Python package
   list is grouped into one log entry when complete; other output is forwarded immediately. It reports an explicit
   error for an OOM-killed driver or an image pull error.
5. The cancellation (`DELETE /dpr/jobs/{job_id}`) deletes the Job: the runner receives SIGTERM and stops EOPF.

#### Asynchronous Job monitoring

![Before and after asynchronous Job monitoring, showing thread pool starvation and isolated pools](../images/async-job-monitoring.svg)

The API uses an asyncio event loop to run many tasks cooperatively. An `async` function does not become
non-blocking automatically: a synchronous network call, `time.sleep()` or a blocking thread join inside it
still blocks the event loop. At an `await`, the current task can suspend and let the loop run other tasks.
For synchronous I/O, a **thread pool** runs calls on reusable worker threads, while the awaiting task yields
to the event loop.

Previously, each processing's entire Kubernetes Job monitor, including its sleep between polls, occupied a
thread in the default asyncio pool for the whole processing. The same pool also handled short API operations
such as OpenAPI validation. With enough concurrent processings to occupy all its threads, an HTTP request could
wait in the pool queue until the proxy returned **504**, even though the processing might later be launched.

The current implementation uses one background asyncio task per processing:

1. The monitor submits the synchronous Kubernetes status and Pod lookup to the **Kubernetes pool**, using
   `await run_blocking("kubernetes", ...)`. The thread is occupied only until that call returns; the event
   loop remains free.
2. The monitor checks the result, then uses `await asyncio.sleep(poll_seconds)`. Unlike `time.sleep()`, this
   suspends the task without blocking the event loop or holding a polling thread. Other monitors and HTTP
   requests can run before the next check.
3. When the Job finishes, the monitor records its result in PostgreSQL. Pod logs are followed separately by
   a dedicated log thread per monitored Job once a suitable Pod is observed; these threads do not belong to
   the polling pool.

Each service process lazily creates two dedicated pools of **up to eight threads each**:

| Pool | Work |
|---|---|
| Kubernetes | Job submission, status/Pod checks and deletion. |
| Dask | Tasktable retrieval, Gateway cluster lookup and conversion storage preflight. |

`run_blocking` submits a synchronous callable to the selected pool, copies the current tracing context and
returns its result or propagates its exception to the awaiting task. More than eight simultaneous calls to one
pool queue until a thread is free; **eight is not a limit on the number of processings monitored**. The executor
does not impose a queue-size bound. Kubernetes requests use 5-second connect and 30-second read timeouts;
`run_blocking` itself does not impose a timeout, and cancelling an await cannot stop a call already running
in a thread. The API's default pool remains separate and is used by operations such as OpenAPI validation and
PostgreSQL calls.

This isolation prevents long-lived monitors or Dask waits from occupying the default pool, but does not guarantee
a response deadline: a slow Dask tasktable, Kubernetes API, database or saturated pool can still delay its own
requests. The polling interval is the delay *after* a check, so call duration and queueing add to the time
between checks. These pools do not increase the CPU or memory available to processor Jobs or Dask workers.

#### Processing Job configuration

| Environment variable | Default | Description |
|---|---|---|
| `DPR_PROCESSING_JOB_NAMESPACE` | `processing` | Namespace of the Jobs. |
| `DPR_PROCESSING_JOB_S3_SECRET` | (required) | Secret with the `S3_ACCESSKEY` and `S3_SECRETKEY` keys. |
| `DPR_PROCESSING_JOB_CONFIG` | `config/processing_job.yaml` | Job template and optional per-processor resource overrides. |
| `DPR_PROCESSING_JOB_POLL_SECONDS` | `5` | Job status polling period. |

Change `template.spec.template.spec.containers[name=eopf-runner].resources` for shared defaults. Kubernetes
uses the request to schedule the driver Pod and enforces the limit at runtime. The optional top-level
`resources` mapping overrides those values for one normalized processor name: lowercase class name without
`Processor`, for example `s1l0`, `s3l1olci`, `s3l2olci` or `conversion`. For example:

```yaml
resources:
  s1l0:
    requests:
      memory: "32Gi"
    limits:
      memory: "32Gi"
```

Only specified request/limit quantities replace template values, so the example preserves the template CPU
settings. Processors without an override retain the template defaults. These settings apply to each **driver
Pod**, not to the separate Dask scheduler or workers. Concurrent Jobs each need their own requested resources;
a Job can remain Pending if no eligible node has enough allocatable capacity.
The local mode supplies a separate 4Gi template with no per-processor override. A custom Helm configuration
must include its own `template` and `resources` mapping: it does not merge with the file in the service image.
Ensure the target node has sufficient allocatable memory before requesting 32Gi.

The service account of rs-dpr-service needs, in the Job namespace: `create` and `delete` on `jobs`, `get` on
`jobs/status`, `create`, `patch` and `delete` on `secrets`, `list` on `pods` and `get` on `pods/log`. The
rs-dpr-service Helm chart always creates these permissions. The former `processingJob.enabled` switch has been removed.

The per-run monitor is an in-process background task; restarting rs-dpr-service does not currently resume monitoring
an existing Kubernetes Job. On shutdown, local monitors are cancelled and queued blocking calls are discarded;
this does not cancel the Kubernetes Jobs themselves. Pod log streams use their own threads, not the polling pool.
The shared template does not set a default start timeout or execution deadline, and
namespace quotas and node placement are deployment responsibilities. Cancellation uses background Job deletion;
the endpoint currently logs Kubernetes deletion errors but still deletes the OGC job record, and a cancellation
before Job creation can race with submission. The 30-second Kubernetes read timeout also applies to the followed
Pod log stream: a processing that emits no logs for 30 seconds can therefore trigger a `Read timed out` warning,
even while it is running normally. When the stream is interrupted, the service reconnects with a backoff and
uses timestamp-based, best-effort resumption. Log rotation and timestamp-boundary cases can lose output;
a normal stream end or HTTP 400/404 stops the relay. Job submission is not an idempotent retry protocol:
on a create or owner-patch error the service
attempts to delete the Job and Secret, including after an ambiguous API timeout. Plan operations and retries with
these limitations in mind.

The separate tasktable endpoint still creates a Dask client and uploads worker-side Python code; it therefore still
requires compatible Python/Dask versions and forwards service environment settings to workers. The driver's
worker storage checks also submit the payload and storage options as Dask task arguments. Job Secrets avoid
serializing the JupyterHub token in the processor driver task, but do not remove all Dask-side credential exposure.

#### Inspect an execution

Use the OGC job identifier returned by the API to find its Kubernetes Job. Replace `<job-id>` below and adjust
the namespace if configured differently:

```shell
kubectl get job -n processing dpr-<job-id>
kubectl get pods -n processing -l batch.kubernetes.io/job-name=dpr-<job-id>
kubectl describe job -n processing dpr-<job-id>
kubectl logs -n processing -f job/dpr-<job-id> -c eopf-runner
```

For a Pending Pod, inspect `kubectl describe pod` for scheduling and image-pull events. For a failed Pod, inspect
the runner container's termination reason as well as its logs: an OOM kill can prevent final log/report upload,
and monitoring samples can miss a short memory peak. Driver and worker memory budgets are independent.

<a id="experimental-standalone-driver"></a>

### Standalone driver

The `rs_dpr_service.runner.eopf_runner` module prepares the payload and starts EOPF outside a Dask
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

Normal API execution supplies this environment through the launcher. Invoking the module in a manually created
Job is also possible, but does not create an OGC job record or start service-side monitoring.
Use unique configuration/report destinations for each run. A SIGKILL can prevent report upload; reusing an S3
destination can leave an older report that does not describe the current execution. Never commit
credential-bearing payloads.

The base image build copies the runner plus `dask/__init__.py`, `dask/storage_access_check.py`,
`utils/runtime.py`, `utils/settings.py`, `utils/logging.py`,
`utils/init_opentelemetry.py` and its dependency `utils/probes.py`, preserving the `rs_dpr_service` package layout.
This reuses the service helpers
without installing the service and its database dependencies. `runner/runner_requirements.txt` lists the runtime
dependencies, including FastAPI and the instrumentation modules imported by the shared OpenTelemetry helper.
EOPF, the processor and `opentelemetry-instrumentation-eopf` remain supplied by the derived processor image;
Python, Dask and Gateway versions remain controlled by the image build. Do not install the full service wheel
in the processor image: its dependency constraints can replace the processor's Python/Dask environment.

#### Local debugging with breakpoints

Follow [Debug a processor locally](https://github.com/RS-PYTHON/rs-documentation/blob/develop/docs/developers/debug-processor.md)
to mount a processor checkout in its existing image and use VS Code.
The tutorial reuses `ProcessorCaller` for preparation, then calls `EORunner` directly with a single-process
`LocalCluster`. Launching the normal runner module instead starts EOPF in a subprocess.
This replaces the old inline execution in rs-dpr-service and does not require a `localcluster` service image.
It is a manual debug session, not an API job or a test of production concurrency.

### Payload file

The payload files follow the format of EOPF CPM v3. Before triggering the processor, the driver runner:

- writes the Dask cluster to use in the `context_managers` section of the payload, with the
  `eopf.dask_utils.dask_context_manager.DaskContext` context manager (Dask Gateway address, cluster instance and
  authentication),
- exports the S3 credentials of the input products (`storage_options` of their `reader_params`) as environment
  variables for the processor: `S3_KEY`, `S3_SECRET`, `S3_URL`, `S3_REGION`, and `S3_SECRETS_JSON_BASE64` that
  defines the `s3input` alias. All the input products must use the same credentials,
- checks that the processor can access its products, so that an access problem stops the job before the processing
  instead of after it. The checks run first in the driver, then as ordinary tasks pinned to each currently active
  Gateway worker, not on their async event loops. The runner waits up to 60 seconds for at least one worker.
  This temporary connection neither scales nor shuts down the existing cluster. Failures prevent EOPF from starting.
  With the experimental `local_cluster` configuration, only the driver is checked: its workers use the same pod
  filesystem and environment. These checks do not guarantee access from workers added or replaced later.
  Product paths must be accessible in both the driver and worker environments; a local file copied only into the
  driver is not shared with Gateway workers. Workflow-step `parameters.temporary_path` is checked only on the
  Gateway workers: processors such as S3L0 use it to stage chunks in distributed tasks, and the driver need not
  mount that directory. With `local_cluster`, it is checked in the Job pod instead. This exception does not apply
  to output products or EOPF's `general_configuration` temporary folders.
  The checks see the disks mounted on the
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
image selected by the `cpm3` Gateway cluster (CPM 3.1.0rc4, with the SAFE reader of eopf-safe 1.0.0rc1).
The service only queries Gateway for the image; no conversion task occupies or connects to a Gateway worker.
The existing cluster selection parameters remain unchanged.

The Job runs `python -u -m rs_dpr_service.runner.conversion_runner`, which launches
[safe_to_zarr.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/safe_to_zarr.py)
in a subprocess. The SAFE product and target Zarr are staged locally, then the Zarr product is uploaded to S3.
EOPF uses its local threaded Dask scheduler, with `DASK_NUM_WORKERS=1` by default to avoid loading several large
measurement TIFFs simultaneously. A value set in the Job template is preserved.

The service sets `JOB_ID`, `INPUT_SAFE_PATH`, `OUTPUT_ZARR_DIR_PATH` and `ZARR_FORMAT` (default `2`)
in the runner environment; the API still accepts `input_safe_path`, `output_zarr_dir_path` and
`zarr_format`. The existing S3 environment variables are supplied by the Job configuration and Secret.
The output name remains `<SAFE basename before its first dot>.zarr` under the requested target directory.

- **Resources and disk:** conversions use the shared Job template, including its default `16Gi` memory limit,
  CPU settings, volumes, scheduling and deadlines. These resources now cover the whole conversion, not just
  orchestration. Provision enough temporary disk for the SAFE and Zarr together; an in-memory `emptyDir` also
  counts toward the pod memory limit. To move staging, mount a disk-backed volume and set `TMPDIR` in the
  `eopf-runner` container of the template. Measure a representative full product before increasing concurrency.
- **Credentials:** the Job uses `DPR_PROCESSING_JOB_S3_SECRET`, not credentials serialized in a Dask task.
  No JupyterHub token or local Gateway credentials are passed to conversion Jobs.
- **Status, logs and cancellation:** the usual Job monitoring and pod logs are used. Deleting the OGC job deletes
  the Kubernetes Job; SIGTERM is forwarded to the conversion subprocess. Container OOM failures are diagnosed
  by the same launcher as processor failures. Blocking S3 preflight checks run outside the API event loop.
- **Result:** the existing JSON result (`message`, `eopf_version`, `safe_uri`, `zarr_uri`, plus any
  `product_format` and `warning`) is written to `/dev/termination-log` before successful exit, then persisted
  as the OGC job message. It is not parsed from logs. Kubernetes limits this file to **4096 bytes**; the runner
  explicitly fails for an oversized result, and the service rejects missing, malformed or incomplete results.
  The produced data may already exist if persisting the result fails; check the target before retrying.

**Upgrade order:** rebuild the Dask base images with the matching rs-dpr-service runner sources, rebuild both
`cpm3/k8s` and `cpm3/local`, then recreate/select the CPM Gateway cluster using the new image before deploying
the updated service. Existing CPM images do not contain the conversion entrypoint. No new Helm value or RBAC
permission is required beyond those already used for processor Jobs.

The input `input_safe_path` is a SAFE directory (`….SAFE`) or a zipped SAFE product (`….SAFE.zip`). A zipped SAFE
product is downloaded and extracted on the local disk of the worker: the archive on S3 is not modified. The S3 reads
are retried with long timeouts, and the download of each file is resumed where it stopped after a failed read, so
that the conversion also works with a slow or degraded object storage.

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

For `s1_l0`, set `pipeline: s1_l0_multi_step` to run CADU processing, APID filtering, and SAR, GPS and AIS
processing as separate CPM units. The units pass intermediate products in memory; the SAR unit still handles
all datatakes internally, without a list of datatake IDs in the task table. HKTM is passed through by the APID
unit. Use the `S01GPSRAW`, `S01AISRAW` and `S01HKMRAW` output IDs in collection mappings for this pipeline.
The existing `s1_l0_full` pipeline remains available.

## Deployment

A Dask client must use the same Python and Dask versions as the Dask cluster it connects to. As the processors don't
all use the same versions, rs-dpr-service is still built and deployed once per Python and Dask version
(`rs-dpr-service-py-<python>-dask-<dask>` applications of
[rs-server-deployment](https://github.com/RS-PYTHON/rs-server-deployment/blob/develop/README.md)). Each instance serves
the `/dpr/processes/<processor>` routes of the processors that use its versions, and the Envoy Gateway routes the
requests to the right instance. The list of the Python and Dask versions used is given in the
[dask-cluster-versions.yml](https://github.com/RS-PYTHON/rs-workflow-env/blob/develop/docker/scripts/dask-cluster-versions.yml)
file of rs-workflow-env.

The remaining constraint is dynamic tasktable retrieval, not driver execution: the driver runs with the selected
cluster image in its own Job. Removing the tasktable client coupling is separate work; do not consolidate
version-specific deployments and routes solely because processing now uses Kubernetes Jobs.

## Experimental configurations

For tests and debugging, the request body can contain an `experimental_config` section (see
[settings.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/utils/settings.py)):

- `local_cluster`: run the processor with a Dask `LocalCluster` created by EOPF inside the driver Job. By default,
  the `LocalCluster` has one worker per CPU, with 10 GiB of memory and a single thread per worker. It can also be
  enabled for all the jobs with the `DPR_LOCAL_CLUSTER=true` environment variable of rs-dpr-service,
- `local_files`: with a `LocalCluster`, download the inputs from the object storage to a local folder, run the
  processor on the local files, then upload the outputs.

The old `localcluster` image and inline service execution are not needed for these options.
For single-process IDE debugging, see [Local debugging with breakpoints](#local-debugging-with-breakpoints).
The tutorial's `processes=False` override is applied directly to the prepared EOPF context; it is not currently
exposed by `experimental_config.local_cluster` in API requests.

## Detect blocking calls with BlockBuster

rs-dpr-service is an asynchronous service (FastAPI, one event loop per process). A blocking call made from the event
loop (file or network I/O, `time.sleep`, a synchronous database or HTTP client, waiting for a thread lock...) freezes
**all** the requests of the service until it returns, including the health probes.
[BlockBuster](https://github.com/cbornet/blockbuster) detects these calls: it patches blocking functions of the
Python standard library and raises a `BlockingError` when one of them is called from a thread running an event loop.
The same calls are allowed in other threads, for example in `asyncio.to_thread` or a synchronous endpoint.

### Where it is enabled

| Where | How | Code |
|---|---|---|
| Unit tests | The autouse `blockbuster` fixture (`blockbuster_ctx`) activates it during each test. | [tests/conftest.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/tests/conftest.py) |
| Local mode ([rs-demo](https://github.com/RS-PYTHON/rs-demo)) and debug Docker images | The application lifespan activates it only if **`RSPY_LOCAL_MODE` and `INSTALLED_BLOCKBUSTER` are both true**. | [runtime_blockbuster.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/utils/runtime_blockbuster.py) |
| Demo tests of the CI | The rs-demo test script checks service logs for `BlockingError`. | [test-rs-demo.sh](https://github.com/RS-PYTHON/rs-demo/blob/develop/test-rs-demo.sh) |

BlockBuster is a `debug` dependency group (also included in `dev`), not a production dependency. The debug Docker
stage installs it from the pinned `requirements-debug.txt` exported by CI, and sets `INSTALLED_BLOCKBUSTER=true`.
It is not imported or activated in production or when local mode is disabled.

### The errors

| Error | Meaning | What to do |
|---|---|---|
| `blockbuster.BlockingError: Blocking call to <function>` | The traceback identifies a blocking call from an event loop. | Fix the code as described below. |
| `--- Logging error ---` followed by a `BlockingError` traceback | A logging handler caught a blocking error and printed it rather than raising it. | Check the traceback and call stack. |
| An unexpected error without a `BlockingError` in the test output | The blocking error may have been caught and replaced. | Check captured logs and exception causes. |
| `BlockingError` in a dependency's background event loop | The blocking call may be outside the service event loop, for example in Dask. | Allow the specific dependency call, or deactivate BlockBuster for a test using a real local cluster. |
| `KeyError` from `checker.functions` | The requested function name does not exist. | Check the exact names in `checker.functions`. |

### How to fix a blocking call

Run blocking work in a thread using `asyncio.to_thread`, use an asynchronous library, or declare an endpoint with
`def` so FastAPI runs it in a thread pool. For example, the static processor tasktables are read in a thread:

```python
async def _load_tasktable(filename: str) -> dict:
    return await asyncio.to_thread(_read_tasktable, filename)
```

If a call cannot be fixed and is harmless, allow it explicitly for the function that makes it in
[runtime_blockbuster.py](https://github.com/RS-PYTHON/rs-dpr-service/blob/develop/rs_dpr_service/utils/runtime_blockbuster.py),
with a comment explaining why. Run the relevant tests and the
[local mode](https://github.com/RS-PYTHON/rs-demo/blob/develop/docs/local-mode.md) demo tests, then search service logs
for `BlockingError`.

## Integrate a new processor

See [DPR processor integration](processor-integration.md).
