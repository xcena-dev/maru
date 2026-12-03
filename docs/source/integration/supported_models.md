(vllm-model-support)=

# Supported Models

Whether MaruKVConnector can store and reuse a model's KV cache in vLLM depends on the structure of the KV cache that vLLM builds for the model. This page lists the structures it stores and the ones it refuses; a structure or setting that is not listed is outside this support description.

The structure table describes the native connector; node store restrictions are listed below:

```{table}
:class: maru-supported-models

| KV cache structure | Models | Single GPU | Tensor parallel |
|---|---|---|---|
| Full attention (MHA, GQA), one KV cache group | Llama 3.1, Qwen3 (dense and MoE) | 🟢 | 🟢 |
| Sliding window + full attention | gpt-oss | 🟢 | 🟢 |
| Gated DeltaNet (Mamba-type) + full attention | Qwen3.5, Qwen3.6, Qwen3.8 (except Flash-Next), Qwen3-Next | 🟢 | 🟢 |
| Sliding-window MLA + compressed MLA latent and indexer cache | DeepSeek-V4.1-Flash | 🟢 | 🟢 |
| Attention groups whose KV heads differ in count or size | Gemma 4, MiMo-V2 | ❌ | ❌ |
| DSA: MLA latent + indexer cache | DeepSeek-V3.2, GLM-5 | ❌ | ❌ |
| Kimi Delta Attention (Mamba-type) + DSA | GLM-5.3-Flash | ❌ | ❌ |
| Chunked local + full attention | Llama 4 | ❌ | ❌ |
```

🟢 means that Maru stores and loads the KV cache of such models, and ❌ that the connector refuses them at startup. Models with several KV cache groups also need the settings in {ref}`vllm-hybrid-models`; DeepSeek-V4.1-Flash has notes of its own in {ref}`vllm-deepseek-v41`.

Pipeline parallelism and decode or prefill context parallelism are refused at startup. See {ref}`vllm-tensor-parallelism` for how each rank stores its part of the KV cache.

## Storage backends

The directly mapped `cxl` backend and local `dram` or `local_cxl` on the node backend (selected by `maru_node`) use the connector's mapped-pool transfer modes. Remote nodes use worker-owned registered staging and direct RDMA, and accept chunkwise storage only: layerwise format and overlapped loads are rejected. The node namespace includes model and KV geometry; different TP sizes do not share node keys.

TP > 1 or multiple KV groups require async loads. Requests containing multimodal inputs, LoRA adapters, cache salts or prompt embeddings are computed without Maru caching. These requests can still run in the engine. See {ref}`vllm-hybrid-models` for group and MLA format restrictions and {ref}`vllm-node-support` for store restrictions.

## Tested models

Each model below has been run with its own weights on the `cxl` backend and on every node store, at the tensor parallel sizes listed. In a run, Maru stores the KV cache of a prompt, vLLM's own prefix cache is cleared, and the same prompt then loads its prefix from Maru alone.

```{table}
:class: maru-tested-models

| Model | Tensor parallel size | `cxl` | Node `dram` | Node `local_cxl` | Node `remote` |
|---|---|---|---|---|---|
| Llama-3.1-8B-Instruct | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3-0.6B | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3-30B-A3B | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| gpt-oss-20b | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3.5-0.8B | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3.6-35B-A3B-FP8 | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3.8-27B-FP8 | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| Qwen3-Next-80B-A3B-Instruct-FP8 | 1, 2 | 🟢 | 🟢 | 🟢 | 🟢 |
| DeepSeek-V4.1-Flash | 4, with expert parallel | 🟢 | 🟢 | 🟢 | 🟢 |
```

The runs used vLLM 0.33.0. Node `remote` was run twice, with a memory node that keeps a `dram` store and with one that keeps a `local_cxl` store. The memory node ran on the GPU node's host and was reached through that host's RDMA NIC.

Two settings were needed beyond those in {ref}`vllm-hybrid-models` and {ref}`vllm-deepseek-v41`:

- Gated DeltaNet models (Qwen3.5, Qwen3.6, Qwen3.8, Qwen3-Next) ran with `--gdn-prefill-backend triton`. With FlashInfer's prefill kernel Maru stores no Mamba-type state, and later requests load nothing ([#139](https://github.com/xcena-dev/maru/issues/139)).
- Node `remote` at TP=2 ran with the GPU node's `budgets.credit_total_max_bytes` raised from its 512 MiB default to 1 GiB. With the default, one rank received no store credit and skipped its stores, and gpt-oss and the Gated DeltaNet models loaded nothing. {doc}`../design_doc/node_storage_service` describes the budgets.

## Reporting results

If you run a model that this page does not list, please [open an issue](https://github.com/xcena-dev/maru/issues) with the model, the versions of vLLM and Maru, the parallel settings and the result.
