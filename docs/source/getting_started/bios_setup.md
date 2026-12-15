# CXL System Setup

This page covers path-backed CXL pools. Clients open a DAX file using the path the Resource Manager provides, such as `/dev/dax0.0`. Set up **DEV_DAX** on each host that maps such a pool, including CXL-attached workers and memory nodes using path-backed `local_cxl`.

For allocator-backed `local_cxl`, follow your allocator's platform instructions and {ref}`configure the Resource Manager's Unix socket <allocator-plugin-deployment>`. GPU workers using remote storage and nodes using only DRAM can continue to {doc}`installation`.

## Intel (GNR)

For multi-host KV sharing on Intel Granite Rapids (GNR), configure the BIOS as follows:

- If a **DDIO** control is available, use it to **disable DDIO**.
- Otherwise, set **`Allocating Write Flows`** to **`Non-Allocating`**.

Option names and menu locations vary by server vendor and BIOS version. If neither option is available, consult your server vendor's documentation.

Apply the setting on every participating host, save the configuration, and reboot.

Apply cross-host visibility settings wherever several hosts directly access the same physical CXL memory. Each memory node owns its regions; the remote store does not map one region through multiple memory nodes.

## AMD (Turin)

Complete your platform's CXL setup, then verify DEV_DAX access below.

## Verify after reboot

On each host mapping a path-backed pool, inspect the CXL/DAX devices:

```bash
# Install the inspection utilities if needed.
sudo apt-get install -y cxl daxctl
sudo cxl list -R -D
sudo daxctl list
ls -l /dev/dax*
```

Confirm that the selected memory is in `devdax` mode and the account running Maru has read/write access to its local device. If it appears as `system-ram`, follow your platform's instructions to provision it as DEV_DAX before continuing.

For multi-node sharing, also configure the CXL fabric to expose the same memory to every host.

BIOS settings alone do not guarantee cross-host cache coherence. See {doc}`../design_doc/consistency_and_safety` for the data-visibility requirements.

Once device access is verified, continue to {doc}`installation`.
