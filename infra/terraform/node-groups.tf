locals {
  # Keep each group within the documented 15-node limit. Larger workload
  # pools use several equally configured groups in the same failure domain.
  group_parts = flatten([
    for pair in setproduct(keys(var.node_groups), var.zones) : [
      for part in range(ceil(var.node_groups[pair[0]].nodes_per_zone / 15)) :
      merge(var.node_groups[pair[0]], {
        key   = "${pair[0]}-${pair[1]}-${format("%02d", part)}"
        pool  = pair[0]
        zone  = pair[1]
        count = min(15, var.node_groups[pair[0]].nodes_per_zone - part * 15)
      })
    ]
  ])
  groups = { for group in local.group_parts : group.key => group }

}
