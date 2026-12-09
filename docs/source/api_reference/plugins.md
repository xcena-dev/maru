# Handler Plugins

Maru core is **vendor-neutral**. Hardware- or vendor-specific behaviour — for example a CXL device's prefetch/pin hints — does not live in the Maru tree. Instead it ships as a **separate package** that registers a `maru.handler_plugins` [entry point](https://packaging.python.org/en/latest/specifications/entry-points/). `MaruHandler` discovers those packages when it is constructed and calls them at a few lifecycle seams. DAX mapping hooks describe the `cxl` backend; node stores do not provide the same mapping callbacks.

The model deliberately follows [vLLM's plugin system](https://blog.vllm.ai/2025/05/12/hardware-plugin.html) (soft-fail) rather than PyTorch's device-backend autoload (hard-fail): a Maru plugin is an *optional optimization*. A plugin that fails to load — or whose hook raises an ordinary exception — is logged and skipped. Plugins still run inside the Handler process and must respect buffer lifetimes and execution costs; exception handling does not make arbitrary plugin behavior harmless.

## Registering a plugin

In the plugin package's `pyproject.toml`:

```toml
[project.entry-points."maru.handler_plugins"]
my_plugin = "my_pkg.plugin:MyPlugin"
```

The entry-point value is a zero-argument callable (a class or factory) that returns an object implementing any subset of `MaruHandlerPlugin`.

## Selecting plugins at runtime

```bash
MARU_PLUGINS=my_plugin,other   # load only these names
                               # unset / empty → load all discovered plugins
```

## The `MaruHandlerPlugin` interface

Every hook is **optional** — a plugin implements only the ones it needs, and `MaruHandler` skips any that are absent. All hooks are best-effort: an exception raised inside one is logged and swallowed.

| Hook | When it runs | Purpose |
|------|--------------|---------|
| `on_init(handler)` | end of `MaruHandler.__init__` (not yet connected — `mapper` is `None`) | cheap setup only |
| `on_batch_retrieve(handler, keys, batch_resp)` | `cxl` batch path, after regions are mapped | issue hints against live mapped memory; runs on the hot path |
| `on_close(handler)` | connected `cxl` close, while regions are mapped and RPC is live (a metadata-only handler maps none) | release resources tied to mapped memory or to hinted requests |
| `on_memory_hint(handler, message)` | on the handler's hint thread, for each read hint, read hint end and read promote of the `cxl` backend whose action the plugin's `hint_actions` names | prepare the bytes a load will read before it starts |
| `contribute_stats() -> dict \| None` | during `get_stats` | returns a dict merged under `stats["plugins"][<PluginClassName>]` |

In `on_batch_retrieve`, `keys[i]` corresponds to `batch_resp.entries[i]`. A found entry exposes a `handle` (region/offset) whose region is already mapped, so a plugin can act on real memory addresses. Its bytes are `kv_length` bytes at `handle.offset + kv_offset` in the DAX device, and `MaruHandler` has checked that this range lies inside the mapped region: an entry that `batch_retrieve` returned `None` for (the region could not be mapped, or the offset and length MaruServer gave fall outside it) is passed as not found.

The node backend (selected by `maru_node`) delegates retrieval and close to `MaruClient` before the DAX hooks. `on_init` and statistics contributions still apply, but a plugin must not assume that DAX mapping or close callbacks follow for every backend. Remote device hooks run on the memory node through `region_extension`; see {doc}`../design_doc/read_hints`.

### Memory hints of the `cxl` backend

With `read_hints` (a vLLM scheduler's handler; `maru_read_hints` in the vLLM connector) or `read_promotes` (a vLLM worker's handler with `maru_async_load`), a handler of the `cxl` backend gives the plugins the hint messages that remote node stores send through the GPU StorageService (`maru-storage --role gpu`) to a memory-node region extension ({doc}`../design_doc/read_hints`), in the same form:

| `message["action"]` | Sent when | `message["ranges"]` |
|------|------|------|
| `read_hint` | the scheduler expects the request to load soon (on arrival, or at its first lookup) | the bytes of the leading stored objects the workers will load (every TP slice and, in layerwise format, every layer of a chunk), chunk by chunk: `{"handle": {"region_id", "offset", "length"}, "offset", "length"}`; the bytes are at `handle["offset"] + offset` in the DAX device, and every range lies inside its region (`offset >= 0`, `length >= 0` and `offset + length <= handle["length"]`; the hint stops before a key whose range does not) |
| `read_hint_end` | the load ended, or the request finished first | empty |
| `read_promote` | the worker starts the load of a request its scheduler hinted | empty |

`message["request"]` is vLLM's request id; the worker's promote names the id the scheduler hinted. A plugin takes hints by naming their actions in a class attribute `hint_actions` (for example `("read_hint", "read_hint_end", "read_promote")`) and implementing `on_memory_hint`. The hook runs on one background thread in the order the hints were given; it never delays a load, and a slow hook only delays the next hints. When the handler closes, every request it hinted and did not end gets its `read_hint_end`, and then `on_close` runs, on a scheduler's metadata-only handler too. Write hints are configured on GPU remote stores and delivered during memory-node reservation.

## Stable accessor surface

```{admonition} Contract — do not break without deprecation
:class: warning

The following `MaruHandler` methods and the hook signatures above are the **public, stable plugin API**. Renaming, removing or changing them requires a deprecation cycle because plugins ship as separate packages.
```

Everything a plugin needs about a *batch* arrives through the `on_batch_retrieve` arguments. These two methods cover the region-mapping state that is not in those arguments:

| Method | Returns |
|--------|---------|
| `MaruHandler.is_region_mapped(region_id: int) -> bool` | whether the region is currently mmap'd |
| `MaruHandler.get_region_dax_path(region_id: int) -> str \| None` | the DAX device path for a mapped region |

```{note}
`on_batch_retrieve` fires for found entries in both owned and shared mapped regions. The region-mapping accessors do not distinguish them. Plugins that act only on shared regions must filter out the IDs returned by `get_owned_region_ids()`, which is outside the stable accessor contract above.
```

## Writing a plugin

A hardware/vendor plugin typically implements `on_batch_retrieve` to issue device hints (prefetch/pin) against the mapped regions of a batch, and `on_close` to release any device resources before regions are unmapped. See [`maru_handler/plugin.py`](https://github.com/xcena-dev/maru/blob/main/maru_handler/plugin.py) for the full interface definition.
