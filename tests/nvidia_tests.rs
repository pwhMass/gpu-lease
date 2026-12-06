use std::collections::BTreeMap;

use gpu_lease::nvidia::{parse_compute_apps, parse_gpu_list, parse_topo_groups, GpuInfo, GpuProcess};

#[test]
fn parses_single_and_multiple_gpu_models_and_rounds_memory() {
    let rows = " 0, GPU-a, NVIDIA GeForce RTX 5060 Ti, 16311 \r\n1,GPU-b,NVIDIA RTX PRO 6000 Blackwell,98304\n";
    let single = parse_gpu_list(rows.lines().next().unwrap());
    assert_eq!(single, [GpuInfo { index: "0".into(), uuid: "GPU-a".into(), name: "NVIDIA GeForce RTX 5060 Ti".into(), vram_gb: 16 }]);
    let combined = parse_gpu_list(rows);
    assert_eq!(combined.len(), 2);
    assert_eq!(combined[1].name, "NVIDIA RTX PRO 6000 Blackwell");
    assert_eq!(combined[1].vram_gb, 96);
}

#[test]
fn gpu_inventory_ignores_malformed_identity_and_handles_unknown_memory() {
    assert!(parse_gpu_list(" \nshort,row\nindex,uuid,name,123\n1, ,unknown,1024\n2,GPU-c,,1024\n").is_empty());
    let rows = parse_gpu_list("0,GPU-a,Example,[N/A]\n1,GPU-b,Example,4294967295");
    assert_eq!(rows[0].vram_gb, 0);
    assert_eq!(rows[1].vram_gb, 4_194_304);
}

#[test]
fn compute_apps_preserve_per_gpu_records_and_ignore_invalid_rows() {
    let map = [("GPU-a".into(), "0".into()), ("GPU-b".into(), "1".into())].into();
    assert!(parse_compute_apps(" \n", &map).is_empty());
    let csv = " GPU-a, 100, 25\nGPU-a,100,25\nGPU-b,100,40\nGPU-b,101,[N/A]\nGPU-c,102,50\nGPU-a,bad,88\nGPU-a,102\n";
    let process = |id: &str, pid, used_mem_mib| GpuProcess { gpu_id: id.into(), pid, used_mem_mib };
    assert_eq!(parse_compute_apps(csv, &map), [process("0",100,25), process("0",100,25), process("1",100,40), process("1",101,0)]);
}

#[test]
fn topology_groups_transitive_fast_links_but_separates_node_and_sys_links() {
    let topo = " GPU0 GPU1 GPU2 GPU3 GPU4 GPU5 CPU Affinity\nGPU0 X NV12 SYS SYS SYS NODE 0-15\nGPU1 NV12 X PIX SYS SYS SYS 0-15\nGPU2 SYS PIX X PXB SYS SYS 0-15\nGPU3 SYS SYS PXB X PHB SYS 0-15\nGPU4 SYS SYS SYS PHB X SYS 0-15\nGPU5 NODE SYS SYS SYS SYS X 16-31\nLegend:\nPIX = bridge";
    let groups = parse_topo_groups(topo);
    for id in ["0", "1", "2", "3", "4"] {
        assert_eq!(groups[id], "sw0");
    }
    assert_eq!(groups["5"], "sw1");
}

#[test]
fn topology_handles_color_single_gpu_invalid_lines_and_noncontiguous_indices() {
    assert!(parse_topo_groups("not a matrix\nGPUbad X PIX\n").is_empty());
    assert_eq!(parse_topo_groups("  GPU0   CPU Affinity\nGPU0 X 0-3\n"), BTreeMap::from([("0".into(), "sw0".into())]));
    let colored = " \x1b[1mGPU2\x1b[0m GPU5 NIC0 CPU Affinity\nGPU2 X \x1b[32mPIX\x1b[0m PHB 0-3\nGPU5 \x1b[32mPIX\x1b[0m X PIX 0-3\nNIC0 PHB PIX X";
    let groups = parse_topo_groups(colored);
    assert_eq!(groups, BTreeMap::from([("2".into(), "sw0".into()), ("5".into(), "sw0".into())]));
}
