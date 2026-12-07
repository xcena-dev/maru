(vllm-model-support)=

# Supported Models

Whether MaruKVConnector can store and reuse a model's KV cache in vLLM depends on the structure of the KV cache that vLLM builds for the model. This page lists the structures it stores and the ones it refuses; a structure or setting that is not listed is outside this support description.

The table gives, for each structure, whether the connector stores it under tensor parallelism and on each storage backend; node store restrictions are listed below:

```{table}
:class: maru-supported-models

| KV cache structure | Models | Tensor parallel | `cxl` | Node `dram` | Node `local_cxl` | Node `remote` |
|---|---|---|---|---|---|---|
| Full attention (MHA, GQA), one KV cache group | Llama 3.1, Qwen3 (dense and MoE) | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Sliding window + full attention | gpt-oss | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Gated DeltaNet (Mamba-type) + full attention | Qwen3.5, Qwen3.6, Qwen3.8 (except Flash-Next), Qwen3-Next | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Sliding-window MLA + compressed MLA latent and indexer cache | DeepSeek-V4.1-Flash | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| Attention groups whose KV heads differ in count or size | Gemma 4, MiMo-V2 | ❌ | ❌ | ❌ | ❌ | ❌ |
| DSA: MLA latent + indexer cache | DeepSeek-V3.2, GLM-5 | ❌ | ❌ | ❌ | ❌ | ❌ |
| Kimi Delta Attention (Mamba-type) + DSA | GLM-5.3-Flash | ❌ | ❌ | ❌ | ❌ | ❌ |
| Chunked local + full attention | Llama 4 | ❌ | ❌ | ❌ | ❌ | ❌ |
```

🟢 means that Maru stores and loads the KV cache of such models, and ❌ that the connector refuses them at startup. Models with several KV cache groups also need the settings in {ref}`vllm-hybrid-models`; DeepSeek-V4.1-Flash has notes of its own in {ref}`vllm-deepseek-v41`.

The storage columns are checked with [`tests/e2e/kv`](https://github.com/xcena-dev/maru/tree/main/tests/e2e/kv), which runs the listed models on each store and compares the KV cache and Mamba-type state that Maru loads with the bytes the model computed.

On vLLM 0.32.1 and later, run Gated DeltaNet models with `--gdn-prefill-backend triton`. These versions can pick FlashInfer's prefill kernel by default, and with that kernel Maru stores no Mamba-type state, so later requests load nothing ([#139](https://github.com/xcena-dev/maru/issues/139)).

Pipeline parallelism and decode or prefill context parallelism are refused at startup. See {ref}`vllm-tensor-parallelism` for how each rank stores its part of the KV cache.

## Storage backends

The directly mapped `cxl` backend and local `dram` or `local_cxl` on the node backend (selected by `maru_node`) use the connector's mapped-pool transfer modes. Remote nodes use worker-owned registered staging and direct RDMA, and accept chunkwise storage only: layerwise format and overlapped loads are rejected. The node namespace includes model and KV geometry; different TP sizes do not share node keys. On a `remote` store above TP=1, raise the GPU node's `budgets.credit_total_max_bytes` so that every rank gets store credit, for example to 1 GiB at TP=2: with the default a rank can be left with none, and its stores are skipped ({doc}`../design_doc/node_storage_service`).

TP > 1 or multiple KV groups require async loads. Requests containing multimodal inputs, LoRA adapters, cache salts or prompt embeddings are computed without Maru caching. These requests can still run in the engine. See {ref}`vllm-hybrid-models` for group and MLA format restrictions and {ref}`vllm-node-support` for store restrictions.

## Reporting results

If you run a model that this page does not list, please [open an issue](https://github.com/xcena-dev/maru/issues) with the model, the versions of vLLM and Maru, the parallel settings and the result.
