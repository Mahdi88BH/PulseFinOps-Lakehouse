# Input data

Source: Alibaba **cluster-trace-gpu-v2023** CSVs. Do not edit these files;
they are the immutable raw input for the loader (Phase 1).

| File | Rows (excl. header) | sha256 |
|------|--------------------:|--------|
| `openb_node_list_all_node.csv` | 1,523 | `912d2af828e76a53ae79dc94bc0d92714a45b82dbad0f544c1a77e21737e0699` |
| `openb_pod_list_gpuspec33.csv` | 8,152 | `d19582ab8143c3d07ca921a54c57f7beebf793ed80d61f819aa98ffee94b0a3b` |

Verify with:

```bash
sha256sum data/*.csv
```

## Headers

- `openb_node_list_all_node.csv`:
  `sn,cpu_milli,memory_mib,gpu,model`
- `openb_pod_list_gpuspec33.csv`:
  `name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time`

## Quirk

Pods have **no** `node_sn` assignment. Pod→node is many-to-many via
`pods.gpu_spec ↔ nodes.model` plus resource capacity. Never fabricate a
pod→node join that fans out `fct_pods`.
