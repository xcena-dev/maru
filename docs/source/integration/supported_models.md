(vllm-model-support)=

# Supported Models

Whether MaruKVConnector can store and reuse a model's KV cache in vLLM depends on the structure of the KV cache that vLLM builds for the model. This page lists the structures it stores and the ones it refuses; a structure or setting that is not listed is outside this support description.

The table gives, for each structure, whether the connector stores it under tensor parallelism and on each storage backend. Restrictions of node stores are listed under Storage backends below.

```{table}
:class: maru-supported-models

| KV cache structure | Models | Tensor parallel | `cxl` | Node `dram` | Node `local_cxl` | Node `remote` |
|---|---|---|---|---|---|---|
| Full attention (MHA, GQA), one KV cache group | Llama 3.1, Qwen3 (dense and MoE) | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Sliding window + full attention | gpt-oss | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Gated DeltaNet (Mamba-type) + full attention | Qwen3.5, Qwen3.6, Qwen3.8, Qwen3-Next | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Gated DeltaNet (Mamba-type) + indexed attention: full attention with compressed indexer keys | Qwen3.8-Flash-Next | 🟢 | 🟢 | 🟢 | ⚪ | ⚪ |
| Sliding-window MLA + compressed MLA latent and indexer cache | DeepSeek-V4.1-Flash | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Attention groups whose KV heads differ in count or size | Gemma 4, MiMo-V2 | ❌ | ❌ | ❌ | ❌ | ❌ |
| DSA: MLA latent + indexer cache | DeepSeek-V3.2, GLM-5 | ❌ | ❌ | ❌ | ❌ | ❌ |
| Kimi Delta Attention (Mamba-type) + DSA | GLM-5.3-Flash | ❌ | ❌ | ❌ | ❌ | ❌ |
| Chunked local + full attention | Llama 4 | ❌ | ❌ | ❌ | ❌ | ❌ |
```

🟢 means that Maru stores and loads the KV cache of such models, ⚪ that the model has not been run on that store, and ❌ that the connector refuses them at startup. Each model family in a 🟢 row has been run with its own weights while Maru stored and loaded its KV cache (Qwen3.8-Flash-Next at TP=2 and TP=4; see {ref}`vllm-qwen38-flash-next`). Models with several KV cache groups also need the settings in {ref}`vllm-hybrid-models`; DeepSeek-V4.1-Flash has notes of its own in {ref}`vllm-deepseek-v41`.

The storage columns are checked with [`tests/e2e/kv`](https://github.com/xcena-dev/maru/tree/main/tests/e2e/kv), which runs a model of each listed family on every store at TP=1 and TP=2 (DeepSeek-V4.1-Flash at TP=4) and compares the KV cache and Mamba-type state that Maru loads with the bytes the model computed. It has no case for Qwen3.8-Flash-Next yet: that row comes from the runs described in {ref}`vllm-qwen38-flash-next`.

On vLLM 0.32.1 and later, run Gated DeltaNet models with `--gdn-prefill-backend triton`. These versions can pick FlashInfer's prefill kernel by default, and with that kernel Maru stores no Mamba-type state, so later requests load nothing ([#139](https://github.com/xcena-dev/maru/issues/139)).

Pipeline parallelism and decode or prefill context parallelism are refused at startup. See {ref}`vllm-tensor-parallelism` for how each rank stores its part of the KV cache.

## Storage backends

The directly mapped `cxl` backend and local `dram` or `local_cxl` on the node backend (selected by `maru_node`) use the connector's mapped-pool transfer modes. Remote nodes use worker-owned registered staging and direct RDMA, and accept chunkwise storage only: layerwise format and overlapped loads are rejected. The node namespace includes model and KV geometry; different TP sizes do not share node keys. On a `remote` store above TP=1, raise the GPU node's `budgets.credit_total_max_bytes` so that every rank gets store credit, for example to 1 GiB at TP=2: with the default a rank can be left with none, and its stores are skipped ({doc}`../design_doc/node_storage_service`).

TP > 1 or multiple KV groups require async loads. Requests containing multimodal inputs, LoRA adapters, cache salts or prompt embeddings are computed without Maru caching. These requests can still run in the engine. See {ref}`vllm-hybrid-models` for group and MLA format restrictions and {ref}`vllm-node-support` for store restrictions.

## Checking a model

[`tests/e2e/kv`](https://github.com/xcena-dev/maru/tree/main/tests/e2e/kv) runs the check behind the storage columns above. It starts MaruServer, the StorageService of a store and `vllm serve`, sends each prompt three times, and compares the KV cache that Maru loads back with the bytes the model computed. Run it from a Maru checkout with the `dev` extra and vLLM installed in the same environment, on a machine with the GPUs and the weights the model needs:

```bash
python -m tests.e2e.kv.run \
    --cases tests/e2e/kv/cases/qwen3.yaml --cases site.yaml \
    --case 'qwen3-0.6b/dram/tp1' --gpus 0 --out /tmp/kv-verify
```

`site.yaml` holds the settings of the machine. `cxl` and `local_cxl` need `dax_path` and a running MaruResourceManager (`rm_address`, default `127.0.0.1:9850`); a `remote` store needs `rdma_addr`, the address of the RDMA NIC its memory node listens on, and `key_file`:

```yaml
site:
  dax_path: /dev/dax0.0
  rdma_addr: 192.0.2.10
  key_file: /path/to/maru.key
```

Each case ends in PASS, FAIL or SETUP. `<out>/summary.md` lists them, and `<out>/<case>/` keeps `result.json`, `analysis.txt` and the process logs.

`tests/e2e/kv/cases/` has one case file per model, and `--list` prints the case names. The harness passes a case's vLLM flags (`vllm_args`) and Maru settings (`kv_extra`, `gpu_storage`, `memory_storage`) through unread. `model` goes to `vllm serve` unchanged: a Hugging Face id, found in or downloaded to the cache that `HF_HOME` names, or a local checkpoint directory; `--set model=<path>` changes it for one run. `matrix` expands a case into one per store and TP size, named `<name>/<store>/tp<tp>`, and `cells` sets fields for the ones that match a pattern. This is `qwen3.yaml`, shortened:

```yaml
cases:
  - name: qwen3-0.6b
    model: Qwen/Qwen3-0.6B
    batch_invariant: true
    vllm_args: ["--max-model-len", "8192", "--gpu-memory-utilization", "0.85", "--max-num-seqs", "4"]
    kv_extra: {maru_async_load: true}
    matrix: {store: [cxl, dram, local_cxl, remote_dram, remote_local_cxl], tp: [1, 2]}
    cells:
      "*/tp1": {gpu_storage: {page_size: 32MiB}, memory_storage: {page_size: 32MiB}}
      "*/tp2": {gpu_storage: {page_size: 16MiB}, memory_storage: {page_size: 16MiB}}
```

`batch_invariant: true` compares the output tokens too; set it only for a model whose every attention layer vLLM's batch invariant mode supports. `extends: <name>` starts a case from another one to change one setting, as the DeepSeek-V4.1-Flash variants in `deepseek_v4.yaml` do. To check another model, add a case file like this one; the [README](https://github.com/xcena-dev/maru/blob/main/tests/e2e/kv/README.md) describes every field.

## Reporting results

If you run a model that this page does not list, please [open an issue](https://github.com/xcena-dev/maru/issues) with the model, the versions of vLLM and Maru, the parallel settings and the result.
