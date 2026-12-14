locals {
  # Каждая группа ограничена 15 узлами. Для больших пулов в одной зоне
  # создаётся несколько групп с одинаковыми параметрами.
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
