---
layout: landing
---

# Maru

```{raw} html
<link rel="stylesheet" href="_static/home/home.css">
<div class="mh">

<section class="hero band">
  <div class="wrap">
    <div>
      <h1>Compute a context once. Reuse its KV on every engine.</h1>
      <p class="lede">Maru is a KV cache store for LLM serving. Engines write the KV they compute into a shared memory pool and load it back by key, so a repeated prefix costs a memory copy instead of a prefill.</p>
      <p class="lede">It runs on shared CXL memory, on the DRAM or CXL of one GPU node, or on a memory node that GPU nodes reach over RDMA, and plugs into vLLM, LMCache, SGLang and NVIDIA Dynamo.</p>
      <div class="cta"><a href="#quick-start">Quick start<small>one GPU node</small></a><a href="#setups">Choose a setup</a></div>
    </div>
    <div>
      <svg id="hero" viewBox="0 0 640 430" role="img" aria-label="Engine A runs prefill on a 32K-token prompt for 2.28 seconds and stores its KV in a shared pool, registering the keys with MaruServer. Engines B and C look the keys up and load the KV in 0.34 seconds each."></svg>
      <div class="ctl">
        <button id="m-on" aria-pressed="true">With Maru</button>
        <button id="m-off" aria-pressed="false">Without Maru</button>
        <button id="replay">Replay</button>
      </div>
      <div class="ctl" role="group" aria-label="Prompt length">
        <span class="lab">Prompt</span>
        <button data-len="0" aria-pressed="false">6.5K</button><button data-len="1" aria-pressed="false">8K</button><button data-len="2" aria-pressed="false">16K</button><button data-len="3" aria-pressed="true">32K tokens</button>
      </div>
      <p class="cap" id="herocap"></p>
    </div>
  </div>
  <div class="wrap meter">
    <div><b>6.7<i>×</i></b><span>faster time to first token when an engine loads a 32K-token prefix that another engine stored, instead of computing it (339 against 2,284 ms, memory node over RDMA)</span></div>
    <div><b>3.9<i>×</i></b><span>lower query TTFT than LMCache P2P at 128K context on one server (784 against 3,032 ms, <code style="background:transparent;color:inherit">cxl</code> backend)</span></div>
    <div><b>12.8<i>×</i></b><span>the tokens per joule of recomputing a 128K prefix (173.7 against 13.6, same server)</span></div>
  </div>
</section>

<section id="scope" class="band">
  <div class="wrap">
    <h2>Engines on one pool compute a prefix once</h2>
    <p class="lede">Put the pool where your engines can reach it. The engines of one GPU node, the GPU nodes on a memory node, or the hosts on one CXL switch then reuse each other's KV.</p>
```

:::{image} source/image/maru_shared_kv_cache.png
:alt: Engine A stores the KV of request 1 in a shared KV cache, and engines B and C load it for requests 2 and 3. The shared KV cache is one of three pools: a CXL memory pool that CXL-attached nodes map directly (cxl), a local memory pool of DRAM or CXL that the engines on one GPU node share (node), or an RDMA memory pool of memory nodes' DRAM or CXL that GPU nodes reach over one-sided RDMA (node with a remote store)
:class: scope-fig
:::

```{raw} html
  </div>
</section>

<section id="picture" class="band">
  <div class="wrap">
    <h2>Maru in four pictures</h2>
    <p class="lede" style="margin-bottom:22px">Think of the KV cache as notebooks an engine writes while reading a long prompt. Maru gives every engine one shared shelf and a catalog of what is on it.</p>
    <div class="comic">
      <img src="_static/home/maru_comic.png" alt="Four-panel explainer comic, How engines share KV with Maru. 1, Without Maru: engines A, B and C each copy the same long document into the same notebooks 1 to 4 by hand. 2, Engine A computes once: engine A puts notebooks 1 to 4 on the Memory pool shelf and hands an index card to the Catalog clerk. 3, Engine B asks, then reads: the clerk, holding only a card, points at the shelf and engine B takes notebooks 1 to 4 from the shelf. 4, Only the new part: engine B writes only a small new notebook 5 for its own question. Bottom line: Compute a context once. Every engine reuses its KV.">
      <div>
        <table>
          <thead><tr><th>In the picture</th><th>In Maru</th></tr></thead>
          <tbody>
            <tr><td>Worker at a desk</td><td>A serving engine (vLLM, SGLang) and its GPU</td></tr>
            <tr><td>Long document</td><td>A prompt that starts with the same text as earlier ones</td></tr>
            <tr><td>Numbered notebooks</td><td>KV of the prompt, one chunk per notebook</td></tr>
            <tr><td>Memory pool shelf</td><td>The shared KV pool: CXL, node DRAM or a memory node</td></tr>
            <tr><td>Catalog clerk and cards</td><td>MaruServer, which records which chunk key sits where</td></tr>
            <tr><td>Notebook 5</td><td>The chunk after the first difference, which the engine computes</td></tr>
          </tbody>
        </table>
        <p class="cap">The clerk never carries a notebook: KV moves between GPU memory and the pool, and MaruServer handles only keys and locations.</p>
      </div>
    </div>
  </div>
</section>

<section id="why" class="band">
  <div class="wrap">
    <h2>What Maru gives a serving cluster</h2>
    <p class="lede" style="margin-bottom:26px">Long system prompts, shared documents and multi-turn chats repeat the same prefix across requests and engines. Maru turns each repeat into a lookup.</p>
    <div class="feat feat5">
      <div><h3>Compute once per pool</h3><p>Without a shared store, every engine that sees the same prefix runs prefill again. With Maru, the first engine stores the KV in a pool and every engine attached to that pool loads it.</p></div>
      <div><h3>One copy, beyond the GPU</h3><p>The pool keeps one copy of each chunk for all engines that share it: host DRAM, local CXL, a memory node or shared CXL. A memory node serves several GPU nodes and evicts by LRU.</p></div>
      <div><h3>Readers skip the writer</h3><p>Stored KV belongs to the node that owns the pool, not to the engine that computed it. A reader asks MaruServer where a chunk is and loads it itself. MaruServer never carries KV bytes.</p></div>
      <div><h3>The path your hardware has</h3><p>Hosts on one CXL switch map one shared pool. Engines on one GPU node map its DRAM or CXL. GPU nodes without CXL reach a memory node over RDMA through worker staging.</p></div>
      <div><h3>A miss costs only prefill</h3><p>A miss or a failed load with <code>kv_load_failure_policy="recompute"</code> runs ordinary prefill. A full GPU-node pool skips new stores instead of failing the request.</p></div>
    </div>
  </div>
</section>

<section id="how-it-works" class="how band">
  <div class="wrap">
    <h2>How a prefix is shared: keys go to the catalog, KV goes to the pool</h2>
    <p class="lede">Follow two requests that share a document but ask different questions.</p>
    <div class="steps" role="group" aria-label="Steps">
      <button id="st0">Chunk keys</button><button id="st1">Engine A stores</button><button id="st2">Engine B looks up</button><button id="st3">Engine B loads</button>
    </div>
    <div class="scroll panel"><svg id="how" viewBox="0 0 960 400" role="img" aria-label="Two prompts are split into chunk keys. Engine A copies KV into pool pages and registers key locations with MaruServer. Engine B looks up the keys, finds four of five, copies those four from the pool into GPU memory and computes the last chunk."></svg></div>
    <div class="legend"><span><svg width="44" height="18"><rect width="44" height="18" rx="4" fill="#0e1a4f"/><line x1="8" y1="9" x2="36" y2="9" stroke="rgba(255,255,255,.85)" stroke-width="7" stroke-linecap="round"/></svg>KV bytes</span><span><svg width="44" height="18"><rect width="44" height="18" rx="4" fill="#0e1a4f"/><line x1="8" y1="9" x2="36" y2="9" stroke="#ffd666" stroke-width="2.5" stroke-dasharray="2 6" stroke-linecap="round"/></svg>keys and locations</span><span><svg width="22" height="16"><rect x="2" y="2" width="18" height="12" rx="3" fill="none" stroke="#2447d6" stroke-width="2.5"/></svg>key found in the catalog</span></div>
    <p id="hownow"></p>
    <p class="cap">On a memory node the copy passes through the worker's own RDMA staging buffer; on shared CXL and node DRAM the worker maps the pool and copies to the GPU directly. Chunk size is set by <code>maru_kv_chunk_tokens</code>; one chunk fills one page.</p>
  </div>
</section>

<section id="setups" class="band">
  <div class="wrap">
    <h2>Choose a setup by where your memory is</h2>
    <p class="lede">Each deployment runs one MaruServer and one backend. Engines share KV with every other engine on the same pool.</p>
    <div class="pick" role="group" aria-label="Setups">
      <button id="su0">CXL memory pool<small>Hosts behind a CXL switch map one pool · <code>cxl</code></small></button>
      <button id="su1">Local memory pool<small>Engines on one server share its DRAM or local CXL · <code>node</code></small></button>
      <button id="su2">RDMA memory pool<small>GPU nodes without CXL share a memory node over RDMA · <code>node</code>, <code>remote</code></small></button>
    </div>
    <div class="setup">
      <svg class="mini" id="mini" viewBox="0 0 440 290" role="img" aria-label="Diagram of the selected setup"></svg>
      <div><dl id="facts"></dl><a class="go" id="start" href="#">Start</a></div>
    </div>
  </div>
</section>

<section id="sizing" class="band" style="padding-top:0">
  <div class="wrap">
    <h2>Size the pool for the prefixes you want to keep</h2>
    <p class="lede" style="margin-bottom:22px">Every token of a stored prefix holds a fixed amount of KV, set by the model. Pick a model, how long your shared prefixes are and how many of them you want to keep at once.</p>
    <div class="calc">
      <div>
        <div class="cg"><span>Model</span><div class="opts" id="c-model"></div></div>
        <div class="cg"><span>Shared prefix length · <output id="c-len-o"></output></span><input id="c-len" type="range" min="10" max="17" step="0.05" value="15"></div>
        <div class="cg"><span>Distinct prefixes kept · <output id="c-n-o"></output></span><input id="c-n" type="range" min="0" max="3.3" step="0.01" value="2"></div>
        <div class="cg"><span>Pool size</span><div class="opts" id="c-pool"></div></div>
      </div>
      <div class="res-card" aria-live="polite">
        <div class="num" id="c-fit"></div>
        <p id="c-msg"></p>
        <div class="track" id="c-track"></div>
        <div class="tk"><span>0</span><span id="c-max"></span></div>
        <p class="cap" id="c-per"></p>
      </div>
    </div>
    <p class="cap" style="margin-top:14px">KV per token = layers × KV heads × head size × 2 (keys and values) × 2 bytes (BF16), from each model's published configuration. The estimate leaves out page rounding and the space the store reserves for itself. On a memory node, the least recently used unpinned prefixes leave when the pool fills; a GPU node's local store skips new ones instead.</p>
  </div>
</section>

<section id="quick-start" class="how band">
  <div class="wrap">
    <h2>Quick start: two vLLM engines share one node's DRAM</h2>
    <p class="lede">You need one Linux server with an NVIDIA GPU, vLLM 0.16 or later and Maru installed (<a href="source/getting_started/installation.html">Installation</a>). No CXL device is needed.</p>
    <div class="qs">
      <div>
        <h3>Start MaruServer and maru-storage</h3>
        <p class="cap">MaruServer records keys. <code>maru-storage</code> owns a 16 GiB DRAM pool and hands pages to engines.</p>
        <div class="code"><button>Copy</button><pre>sudo install -d -o "$USER" /run/maru
maru-server --backend node --port 5556

cat &gt; gpu.json &lt;&lt;'EOF'
{"node_id": "gpu-1",
 "server": "tcp://127.0.0.1:5556",
 "page_size": "32MiB",
 "tiers": [{"store": "dram", "size": "16GiB"}]}
EOF
maru-storage --role gpu --config gpu.json</pre></div>
      </div>
      <div>
        <h3>Start two engines on the same store</h3>
        <p class="cap">Run it again with <code>engine-2</code>, port 8001 and the other GPU. Both engines use the same namespace, so their keys match.</p>
        <div class="code"><button>Copy</button><pre>CUDA_VISIBLE_DEVICES=0 vllm serve Qwen/Qwen3-0.6B \
  --port 8000 --kv-transfer-config '{
  "kv_connector": "MaruKVConnector",
  "kv_connector_module_path": "maru_vllm",
  "kv_role": "kv_both",
  "kv_load_failure_policy": "recompute",
  "kv_connector_extra_config": {
    "maru_node": "/run/maru/node.sock",
    "maru_engine_id": "engine-1",
    "maru_cache_namespace": "qwen3-0.6b",
    "maru_async_load": true}}'</pre></div>
      </div>
      <div>
        <h3>Send one prompt to each engine</h3>
        <p class="cap">Engine B's external-cache counters rise: it loaded the prefix that engine A computed.</p>
        <div class="code"><button>Copy</button><pre>python3 send.py http://127.0.0.1:8000
python3 send.py http://127.0.0.1:8001

curl -s http://127.0.0.1:8001/metrics | grep \
  -E 'external_prefix_cache_hits_total|external_kv_transfer'</pre></div>
      </div>
    </div>
    <p class="cap" style="margin-top:18px">The full walkthrough, with <code>send.py</code>, a pinned model revision and a check that runs without a GPU, is in <a href="source/getting_started/quick_start.html">Quick Start</a>.</p>
  </div>
</section>

<section id="results" class="band">
  <div class="wrap res">
    <div>
      <h2>On one node, Maru on CXL cut query TTFT 2.7–3.9× against LMCache P2P</h2>
      <p class="cap">Query TTFT P50 when the second engine reuses KV the first one stored, by context length, one request at a time.</p>
      <div id="ttft"></div>
      <div class="key"><span><i style="background:var(--blue)"></i>Maru, <code>cxl</code> backend</span><span><i style="background:#c9cfdd"></i>LMCache P2P backend</span></div>
    </div>
    <div>
      <h3>Tokens per joule at 128K context</h3>
      <p class="big">12.8×</p>
      <p class="cap" style="margin-bottom:6px">the tokens per joule of recomputing the prefix (173.7 against 13.6).</p>
      <div id="tpj"></div>
    </div>
  </div>
  <div class="wrap"><p class="cap" style="margin-top:14px">Measured on one server: 2× RTX PRO 6000 on separate NUMA nodes, 6 CXL Type-3 expanders, Llama-3.1-8B-Instruct, vLLM 0.13.0. LMCache P2P uses NIXL/UCX over TCP loopback with a CPU DRAM store. These runs cover the <code>cxl</code> backend; node-store and memory-node results will be published separately. Details: <a href="source/performance/lmcache.html">LMCache benchmark</a>.</p></div>
</section>

<section id="docs" class="how band">
  <div class="wrap">
    <h2>Find the page for what you are doing</h2>
    <div class="map" id="map"></div>
    <div class="name"><b>마루</b><span>Maru is named after the open wooden floor at the centre of a Korean house, where every room meets and people gather and share.</span></div>
  </div>
</section>
</div>
<script src="_static/home/home.js"></script>
```

```{toctree}
:maxdepth: 2
:caption: Learn
:hidden:

How Maru works <source/design_doc/architecture_overview>
Memory model <source/design_doc/memory_model>
KV cache management <source/design_doc/kv_cache_management>
Consistency and safety <source/design_doc/consistency_and_safety>
```

```{toctree}
:maxdepth: 2
:caption: Deploy
:hidden:

Installation <source/getting_started/installation>
Quick start <source/getting_started/quick_start>
Choose a setup <source/getting_started/deployments/index>
CXL system setup <source/getting_started/bios_setup>
```

```{toctree}
:maxdepth: 2
:caption: Connect an engine
:hidden:

vLLM <source/integration/vllm>
LMCache <source/integration/lmcache>
SGLang HiCache <source/integration/sglang>
NVIDIA Dynamo <source/integration/dynamo>
Supported models <source/integration/supported_models>
```

```{toctree}
:maxdepth: 1
:caption: Operate
:hidden:

Prefetch hints <source/design_doc/read_hints>
Resource Manager admin (maru-rm-ctl) <source/api_reference/maru_rm_ctl>
Examples <source/getting_started/examples/index>
Benchmark <source/performance/lmcache>
```

```{toctree}
:maxdepth: 1
:caption: Reference
:hidden:

Python API <source/api_reference/api>
Configuration <source/api_reference/config>
Handler plugins <source/api_reference/plugins>
MaruFS (proposal) <source/design_doc/maru_fs>
```

```{toctree}
:caption: Contact
:hidden:

Contact Us <https://xcena.com/Contact>
```
