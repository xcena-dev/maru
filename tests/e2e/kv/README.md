# Model KV verification

Checks on real models that Maru returns exactly the KV it stored. Each case starts a MaruServer, the StorageService(s) of its store and a `vllm serve` with a test subclass of `MaruKVConnector`, sends a probe, and stops everything. It needs GPUs, the model weights and, for some stores, CXL or RDMA hardware, so CI does not run it. CI runs the unit tests of its pass/fail logic (`tests/unit/test_e2e_kv_analyze.py`, `test_e2e_kv_judge.py`), one for each way a broken load could pass, and a check that the connector still has the names `kvcheck.py` reads (`test_e2e_kv_kvcheck.py`).

## What it checks

For each prompt (token ids, 256 × `probe.chunks` + 1 tokens) the probe sends:

1. **R1**: nothing is cached; vLLM computes the prompt and Maru stores its KV.
2. **R2**: the same prompt hits vLLM's own prefix cache.
3. `POST /reset_prefix_cache` empties vLLM's prefix cache; Maru keeps its copy.
4. **R3**: the same prompt can reuse KV only from Maru.

Every request is greedy, ignores EOS, generates `probe.max_tokens` tokens and returns the top-5 logprobs by token id.

| Check | Passes when | Cases |
|---|---|---|
| Load proof | R1 and R2 hit nothing in Maru, R2 hits vLLM's prefix cache, R3 hits nothing in vLLM's prefix cache and hits Maru for at least the case's `min_hit` tokens, and vLLM's `external_kv_transfer` token count equals R3's Maru hit | all |
| KV bytes | every block (and Mamba-type state) Maru loaded in R3 has the bytes the model computed for the same rank, layer and token prefix in R1; every rank loaded; no loaded KV block is all zero | all |
| Output | R3's tokens, sampled logprobs and top-5 logprobs equal R1's and R2's bit for bit | `batch_invariant: true` |

Without vLLM's batch invariant mode a full prefill and a prefill after a cache hit can round differently even when Maru returns every byte, so cases with `batch_invariant: false` record their outputs without judging them and rely on the byte comparison. The connector subclass (`kvcheck.py`) records a digest of the GPU blocks after the prefill forward and after Maru's load; it synchronizes the device at each record, so it does not show timing races between copies and the forward.

A negative control (`--corrupt MODE`, `--corrupt-target kv|state`) corrupts what Maru loaded before the forward reads it: one low bit (`lsb`), one high bit (`msb`), a zeroed block (`zero`) or a block overwritten by its neighbour (`swap`). It passes when every check the case's `expect_corrupt_detected` lists catches it; the summary also shows in how many prompts the output changed. It is refused with layerwise objects, which load without a single point between the load and the forward.

Each case ends in one status: PASS; FAIL; SETUP (a process never became ready, or a setting is missing).

## Running

```bash
python -m tests.e2e.kv.run \
    --cases tests/e2e/kv/cases/qwen3.yaml --cases ~/site.yaml \
    --case 'qwen3-0.6b/dram/tp1' --gpus 0 --out /tmp/kv-verify
```

- `--cases` takes one or more files; `--case` takes fnmatch patterns (default: every case). `--list` prints the case names.
- `--gpus` is the `CUDA_VISIBLE_DEVICES` value for the GPU node and vLLM; a TP case needs as many GPUs.
- `--python` is the interpreter for the Maru processes (default: the one running the harness), and `vllm` is looked up next to it unless `--vllm` names it.
- Overrides without editing a file: `--set FIELD=VALUE` (`--set store=cxl`, `--set probe.chunks=10`, `--set model=/path/to/checkpoint`), `--vllm-arg=--enforce-eager`, `--kv-extra KEY=VALUE`, `--env NAME=VALUE`, `--server-arg ARG`, `--site KEY=VALUE`. Values parse as JSON when they can.
- The exit status is 0 when every case is PASS.

Results go to `<out>/<case>/` (`result.json`, the process logs, `kvcheck/` and `analysis.txt`) and to `<out>/summary.md`. `result.json` keeps the hit counts, both output comparisons, the byte comparison, the verdict and its reasons, and every process's command line and the environment the case and the harness set, with the Maru commit and the vLLM version.

## Case files

A YAML file holds an optional `site:` mapping and a `cases:` list. Each file in `cases/` describes one model; this is `qwen3.yaml`, shortened:

```yaml
cases:
  - name: qwen3-0.6b
    model: Qwen/Qwen3-0.6B
    batch_invariant: true
    min_hit: 3840
    vllm_args: ["--max-model-len", "8192", "--gpu-memory-utilization", "0.85", "--max-num-seqs", "4"]
    kv_extra: {maru_async_load: true}
    matrix: {store: [cxl, dram, local_cxl, remote_dram, remote_local_cxl], tp: [1, 2]}
    cells:
      "*/tp1": {gpu_storage: {page_size: 32MiB}, memory_storage: {page_size: 32MiB}}
      "*/tp2": {gpu_storage: {page_size: 16MiB}, memory_storage: {page_size: 16MiB}}
```

`matrix` expands it into ten cases, `qwen3-0.6b/<store>/tp<tp>`, and `cells` sets fields for the ones that match a pattern. `extends` starts a case from another one to change one setting, as the DeepSeek-V4.1-Flash variants in `deepseek_v4.yaml` do.

| Field | Meaning |
|---|---|
| `name`, `model` | case name; model passed to `vllm serve` unchanged: a Hugging Face id, found in or downloaded to the cache that `HF_HOME` names, or a local checkpoint directory |
| `store` | `cxl`, `dram`, `local_cxl`, `remote_dram` or `remote_local_cxl` (remote: a memory node with that store, on this host) |
| `tp` | tensor parallel size |
| `batch_invariant` | run with `VLLM_BATCH_INVARIANT=1` and judge the outputs |
| `min_hit` | the fewest prompt tokens R3 must take from Maru: with the default probe, the R3 Maru hit of a passing run. A lower hit means Maru loaded only part of the prefix |
| `probe` | `prompts` (3), `max_tokens` (32), `chunks` (15) |
| `expect_corrupt_detected` | `<kv\|state>:<mode>` → checks that must catch it (`bytes`, `output`) |
| `vllm_args` | appended to `vllm serve` |
| `kv_extra` | merged into `kv_connector_extra_config` |
| `env` | environment of vLLM (string values; quote numbers) |
| `server_args` | appended to the MaruServer command |
| `gpu_storage`, `memory_storage` | merged into the StorageService configs the harness writes |
| `extends` | start from another case: mappings merge, lists append, scalars are replaced |
| `matrix` | `{store: [...], tp: [...]}`: run one case per cell, named `<name>/<store>/tp<tp>` |
| `cells` | `"<store>/tp<tp>"` patterns → fields merged into the matching cells, in order |

The harness owns `--host`, `--port`, `--tensor-parallel-size`, `--served-model-name` and `--kv-transfer-config` of `vllm serve`, prefix caching, and the `VLLM_SERVER_DEV_MODE`, `VLLM_BATCH_INVARIANT`, `CUDA_VISIBLE_DEVICES`, `PYTHONPATH` and `MARU_E2E_*` variables; a case that sets one is refused. `extends` names a case as written in a file; a case that extends a matrix base inherits neither its `matrix` nor its `cells`.

`site:` holds the machine's settings, kept in a file outside the repository: `dax_path` for `cxl` and `local_cxl`, which also need a running MaruResourceManager at `rm_address` (default `127.0.0.1:9850`), and for remote stores `rdma_addr` (the RDMA NIC address the memory node listens on) and `key_file`:

```yaml
site:
  dax_path: /dev/dax0.0
  rdma_addr: 192.0.2.10
  key_file: /path/to/maru.key
```

The example addresses are placeholders. Settings a machine needs for every case, such as NCCL variables, go on the command line with `--env` and `--vllm-arg`.

## Adding a model

Add `cases/<model>.yaml` with a `matrix` over the stores and TP sizes, the vLLM flags the model needs in `vllm_args`, and node page sizes in `cells` large enough for one chunk's largest object. Set `batch_invariant: true` only if vLLM's batch invariant mode supports every attention layer of the model; run one cell first and check that R3 equals R1 exactly. Set `min_hit` to the R3 Maru hit that `summary.md` reports for a passing run.
