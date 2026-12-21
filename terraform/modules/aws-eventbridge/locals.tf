locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  sanitized_bus_names = {
    for bus_name, cfg in var.event_buses : bus_name => merge(cfg, {
      bus_id        = trim(substr("${var.name_prefix}-eb-${replace(lower(bus_name), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      pubsub_name   = trim(substr("${var.name_prefix}-eb-${replace(lower(bus_name), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      effective_kms = cfg.kms_key_name != null ? cfg.kms_key_name : var.cmek_kms_key_id
      is_eventarc   = cfg.backend_mode == "eventarc_advanced"
      is_pubsub     = cfg.backend_mode == "pubsub_hybrid"
    })
  }

  eventarc_buses = {
    for k, v in local.sanitized_bus_names : k => v if v.is_eventarc
  }

  pubsub_hybrid_buses = {
    for k, v in local.sanitized_bus_names : k => v if v.is_pubsub
  }

  # Pure-HCL EventBridge EventPattern JSON -> Eventarc Advanced CEL compiler.
  # Supports root + up to 5 nested object/$or hops (covers $or + 3-level detail sub-objects)
  # with strict type guards so malformed or nested patterns never crash terraform plan.
  decoded_patterns = {
    for r_name, r in var.rules : r_name => (
      r.event_pattern_json == null ? null : (
        trimspace(r.event_pattern_json) == "" ? null : try(jsondecode(r.event_pattern_json), null)
      )
    )
  }

  eb_nodes_0 = {
    for r_name, pat in local.decoded_patterns : r_name => {
      id          = r_name
      r_name      = r_name
      in_detail   = false
      detail_segs = tolist([])
      obj_json    = jsonencode(pat)
    }
    if pat != null && can(keys(pat))
  }

  eb_leaves_0 = flatten([
    for node_id, node in local.eb_nodes_0 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_nodes_1 = {
    for n in concat(
      flatten([
        for node_id, node in local.eb_nodes_0 : flatten([
          for k, v in jsondecode(node.obj_json) : [
            for bi, br in v : {
              id          = "${node.id}/$or/${bi}"
              r_name      = node.r_name
              in_detail   = node.in_detail
              detail_segs = node.detail_segs
              obj_json    = jsonencode(br)
            }
            if br != null && can(keys(br))
          ]
          if k == "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
        ])
      ]),
      flatten([
        for node_id, node in local.eb_nodes_0 : [
          for k, v in jsondecode(node.obj_json) : {
            id          = "${node.id}/${jsonencode(k)}"
            r_name      = node.r_name
            in_detail   = node.in_detail || k == "detail"
            detail_segs = node.in_detail ? concat(node.detail_segs, [k]) : tolist([])
            obj_json    = jsonencode(v)
          }
          if k != "$or" && v != null && can(keys(v))
        ]
      ])
    ) : n.id => n
  }

  eb_leaves_1 = flatten([
    for node_id, node in local.eb_nodes_1 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_nodes_2 = {
    for n in concat(
      flatten([
        for node_id, node in local.eb_nodes_1 : flatten([
          for k, v in jsondecode(node.obj_json) : [
            for bi, br in v : {
              id          = "${node.id}/$or/${bi}"
              r_name      = node.r_name
              in_detail   = node.in_detail
              detail_segs = node.detail_segs
              obj_json    = jsonencode(br)
            }
            if br != null && can(keys(br))
          ]
          if k == "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
        ])
      ]),
      flatten([
        for node_id, node in local.eb_nodes_1 : [
          for k, v in jsondecode(node.obj_json) : {
            id          = "${node.id}/${jsonencode(k)}"
            r_name      = node.r_name
            in_detail   = node.in_detail || k == "detail"
            detail_segs = node.in_detail ? concat(node.detail_segs, [k]) : tolist([])
            obj_json    = jsonencode(v)
          }
          if k != "$or" && v != null && can(keys(v))
        ]
      ])
    ) : n.id => n
  }

  eb_leaves_2 = flatten([
    for node_id, node in local.eb_nodes_2 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_nodes_3 = {
    for n in concat(
      flatten([
        for node_id, node in local.eb_nodes_2 : flatten([
          for k, v in jsondecode(node.obj_json) : [
            for bi, br in v : {
              id          = "${node.id}/$or/${bi}"
              r_name      = node.r_name
              in_detail   = node.in_detail
              detail_segs = node.detail_segs
              obj_json    = jsonencode(br)
            }
            if br != null && can(keys(br))
          ]
          if k == "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
        ])
      ]),
      flatten([
        for node_id, node in local.eb_nodes_2 : [
          for k, v in jsondecode(node.obj_json) : {
            id          = "${node.id}/${jsonencode(k)}"
            r_name      = node.r_name
            in_detail   = node.in_detail || k == "detail"
            detail_segs = node.in_detail ? concat(node.detail_segs, [k]) : tolist([])
            obj_json    = jsonencode(v)
          }
          if k != "$or" && v != null && can(keys(v))
        ]
      ])
    ) : n.id => n
  }

  eb_leaves_3 = flatten([
    for node_id, node in local.eb_nodes_3 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_nodes_4 = {
    for n in concat(
      flatten([
        for node_id, node in local.eb_nodes_3 : flatten([
          for k, v in jsondecode(node.obj_json) : [
            for bi, br in v : {
              id          = "${node.id}/$or/${bi}"
              r_name      = node.r_name
              in_detail   = node.in_detail
              detail_segs = node.detail_segs
              obj_json    = jsonencode(br)
            }
            if br != null && can(keys(br))
          ]
          if k == "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
        ])
      ]),
      flatten([
        for node_id, node in local.eb_nodes_3 : [
          for k, v in jsondecode(node.obj_json) : {
            id          = "${node.id}/${jsonencode(k)}"
            r_name      = node.r_name
            in_detail   = node.in_detail || k == "detail"
            detail_segs = node.in_detail ? concat(node.detail_segs, [k]) : tolist([])
            obj_json    = jsonencode(v)
          }
          if k != "$or" && v != null && can(keys(v))
        ]
      ])
    ) : n.id => n
  }

  eb_leaves_4 = flatten([
    for node_id, node in local.eb_nodes_4 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_nodes_5 = {
    for n in concat(
      flatten([
        for node_id, node in local.eb_nodes_4 : flatten([
          for k, v in jsondecode(node.obj_json) : [
            for bi, br in v : {
              id          = "${node.id}/$or/${bi}"
              r_name      = node.r_name
              in_detail   = node.in_detail
              detail_segs = node.detail_segs
              obj_json    = jsonencode(br)
            }
            if br != null && can(keys(br))
          ]
          if k == "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
        ])
      ]),
      flatten([
        for node_id, node in local.eb_nodes_4 : [
          for k, v in jsondecode(node.obj_json) : {
            id          = "${node.id}/${jsonencode(k)}"
            r_name      = node.r_name
            in_detail   = node.in_detail || k == "detail"
            detail_segs = node.in_detail ? concat(node.detail_segs, [k]) : tolist([])
            obj_json    = jsonencode(v)
          }
          if k != "$or" && v != null && can(keys(v))
        ]
      ])
    ) : n.id => n
  }

  eb_leaves_5 = flatten([
    for node_id, node in local.eb_nodes_5 : [
      for k, v in jsondecode(node.obj_json) : {
        id = "${node.id}/${jsonencode(k)}"
        parent = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload" : "Payload.${join(".", node.detail_segs)}")
          : (contains(["source", "detail-type", "id", "resources"], k) ? "message" : "message.attributes")
        )
        leaf = (
          node.in_detail ? k : (
            k == "detail-type" ? "ebdetailtype" : (k == "resources" ? "ebresources" : k)
          )
        )
        full = (
          node.in_detail
          ? (length(node.detail_segs) == 0 ? "Payload.${k}" : "Payload.${join(".", node.detail_segs)}.${k}")
          : (
            k == "source" ? "message.source" : (
              k == "detail-type" ? "message.ebdetailtype" : (
                k == "id" ? "message.id" : (
                  k == "resources" ? "message.ebresources" : format("message.attributes[%s]", jsonencode(k))
                )
              )
            )
          )
        )
        matchers_json = jsonencode(v)
      }
      if k != "$or" && v != null && can(length(v)) && !can(tostring(v)) && !can(keys(v))
    ]
  ])

  eb_all_leaves = concat(
    local.eb_leaves_0,
    local.eb_leaves_1,
    local.eb_leaves_2,
    local.eb_leaves_3,
    local.eb_leaves_4,
    local.eb_leaves_5,
  )

  eb_leaf_clauses = {
    for item in local.eb_all_leaves : item.id => [
      for m in jsondecode(item.matchers_json) : (
        m == null ? format("%s == null", item.full) : (
          try(m == true || m == false, false) ? format("%s == %s", item.full, m ? "true" : "false") : (
            try(m + 0 == m, false) ? format("double(%s) == %s", item.full, jsonencode(m)) : (
              try(tostring(m) == m, false) ? format("%s == %s", item.full, jsonencode(m)) : (
                can(keys(m)) ? (
                  contains(keys(m), "prefix") ? (
                    try(m.prefix != null && tostring(m.prefix) == m.prefix, false)
                    ? format("%s.startsWith(%s)", item.full, jsonencode(m.prefix))
                    : (
                      try(can(keys(m.prefix)) && m.prefix["equals-ignore-case"] != null && tostring(m.prefix["equals-ignore-case"]) == m.prefix["equals-ignore-case"], false)
                      ? format("%s.lowerAscii().startsWith(%s)", item.full, jsonencode(lower(m.prefix["equals-ignore-case"])))
                      : "false"
                    )
                    ) : (
                    contains(keys(m), "suffix") ? (
                      try(m.suffix != null && tostring(m.suffix) == m.suffix, false)
                      ? format("%s.endsWith(%s)", item.full, jsonencode(m.suffix))
                      : (
                        try(can(keys(m.suffix)) && m.suffix["equals-ignore-case"] != null && tostring(m.suffix["equals-ignore-case"]) == m.suffix["equals-ignore-case"], false)
                        ? format("%s.lowerAscii().endsWith(%s)", item.full, jsonencode(lower(m.suffix["equals-ignore-case"])))
                        : "false"
                      )
                      ) : (
                      contains(keys(m), "equals-ignore-case") ? (
                        try(m["equals-ignore-case"] != null && tostring(m["equals-ignore-case"]) == m["equals-ignore-case"], false)
                        ? format("%s.lowerAscii() == %s", item.full, jsonencode(lower(m["equals-ignore-case"])))
                        : "false"
                        ) : (
                        contains(keys(m), "exists") ? (
                          try(m.exists == true || m.exists == false, false)
                          ? (m.exists ? format("(%s in %s)", jsonencode(item.leaf), item.parent) : format("!(%s in %s)", jsonencode(item.leaf), item.parent))
                          : "false"
                          ) : (
                          contains(keys(m), "wildcard") ? (
                            try(m.wildcard != null && tostring(m.wildcard) == m.wildcard, false)
                            ? format("%s.matches(%s)", item.full, jsonencode("^${replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(m.wildcard, "\\", "\\\\"), ".", "\\."), "+", "\\+"), "?", "\\?"), "(", "\\("), ")", "\\)"), "|", "\\|"), "[", "\\["), "]", "\\]"), "{", "\\{"), "}", "\\}"), "^", "\\^"), "$", "\\$"), "*", ".*")}$"))
                            : "false"
                            ) : (
                            contains(keys(m), "cidr") ? (
                              try(m.cidr != null && tostring(m.cidr) == m.cidr, false)
                              ? format("cidrMatch(%s, %s)", item.full, jsonencode(m.cidr))
                              : "false"
                              ) : (
                              contains(keys(m), "numeric") ? (
                                try(length(m.numeric) == 2 && m.numeric[0] != null && tostring(m.numeric[0]) == m.numeric[0] && contains(["=", "!=", "<", "<=", ">", ">="], m.numeric[0]) && m.numeric[1] + 0 == m.numeric[1], false)
                                ? format("double(%s) %s %s", item.full, m.numeric[0] == "=" ? "==" : m.numeric[0], jsonencode(m.numeric[1]))
                                : (
                                  try(length(m.numeric) == 4 && m.numeric[0] != null && tostring(m.numeric[0]) == m.numeric[0] && contains([">", ">="], m.numeric[0]) && m.numeric[1] + 0 == m.numeric[1] && m.numeric[2] != null && tostring(m.numeric[2]) == m.numeric[2] && contains(["<", "<="], m.numeric[2]) && m.numeric[3] + 0 == m.numeric[3], false)
                                  ? format("(double(%s) %s %s && double(%s) %s %s)", item.full, m.numeric[0], jsonencode(m.numeric[1]), item.full, m.numeric[2], jsonencode(m.numeric[3]))
                                  : "false"
                                )
                                ) : (
                                contains(keys(m), "anything-but") ? (
                                  try(m["anything-but"] != null && tostring(m["anything-but"]) == m["anything-but"], false)
                                  ? format("(%s in %s && %s != %s)", jsonencode(item.leaf), item.parent, item.full, jsonencode(m["anything-but"]))
                                  : (
                                    try(m["anything-but"] + 0 == m["anything-but"], false)
                                    ? format("(%s in %s && double(%s) != %s)", jsonencode(item.leaf), item.parent, item.full, jsonencode(m["anything-but"]))
                                    : (
                                      try(m["anything-but"] != null && can(length(m["anything-but"])) && !can(tostring(m["anything-but"])) && !can(keys(m["anything-but"])), false)
                                      ? format("(%s in %s && !(%s in %s))", jsonencode(item.leaf), item.parent, item.full, jsonencode(m["anything-but"]))
                                      : (
                                        can(keys(m["anything-but"])) ? (
                                          try(m["anything-but"].prefix != null && tostring(m["anything-but"].prefix) == m["anything-but"].prefix, false)
                                          ? format("(%s in %s && !%s.startsWith(%s))", jsonencode(item.leaf), item.parent, item.full, jsonencode(m["anything-but"].prefix))
                                          : (
                                            try(m["anything-but"].suffix != null && tostring(m["anything-but"].suffix) == m["anything-but"].suffix, false)
                                            ? format("(%s in %s && !%s.endsWith(%s))", jsonencode(item.leaf), item.parent, item.full, jsonencode(m["anything-but"].suffix))
                                            : (
                                              try(m["anything-but"]["equals-ignore-case"] != null && tostring(m["anything-but"]["equals-ignore-case"]) == m["anything-but"]["equals-ignore-case"], false)
                                              ? format("(%s in %s && %s.lowerAscii() != %s)", jsonencode(item.leaf), item.parent, item.full, jsonencode(lower(m["anything-but"]["equals-ignore-case"])))
                                              : (
                                                try(m["anything-but"].wildcard != null && tostring(m["anything-but"].wildcard) == m["anything-but"].wildcard, false)
                                                ? format("(%s in %s && !%s.matches(%s))", jsonencode(item.leaf), item.parent, item.full, jsonencode("^${replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(m["anything-but"].wildcard, "\\", "\\\\"), ".", "\\."), "+", "\\+"), "?", "\\?"), "(", "\\("), ")", "\\)"), "|", "\\|"), "[", "\\["), "]", "\\]"), "{", "\\{"), "}", "\\}"), "^", "\\^"), "$", "\\$"), "*", ".*")}$"))
                                                : "false"
                                              )
                                            )
                                          )
                                        ) : "false"
                                      )
                                    )
                                  )
                                ) : format("has(%s)", item.full)
                              )
                            )
                          )
                        )
                      )
                    )
                  )
                ) : "false"
              )
            )
          )
        )
      )
    ]
  }

  eb_leaf_cel = {
    for item in local.eb_all_leaves : item.id => (
      length(jsondecode(item.matchers_json)) == 0 ? format("has(%s)", item.full) : (
        length(local.eb_leaf_clauses[item.id]) == 1 ? local.eb_leaf_clauses[item.id][0] : (
          alltrue([for x in jsondecode(item.matchers_json) : x != null && try(tostring(x) == x, false)])
          ? format("(%s in %s)", item.full, item.matchers_json)
          : format("(%s)", join(" || ", local.eb_leaf_clauses[item.id]))
        )
      )
    )
  }

  eb_cel_5 = {
    for node_id, node in local.eb_nodes_5 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" ? "true" : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? (
              node.in_detail
              ? format("has(Payload.%s)", join(".", concat(node.detail_segs, [k])))
              : (k == "detail" ? "has(Payload)" : format("has(message.attributes[%s])", jsonencode(k)))
            )
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  eb_cel_4 = {
    for node_id, node in local.eb_nodes_4 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" && jsondecode(node.obj_json)[k] != null && can(length(jsondecode(node.obj_json)[k])) && !can(tostring(jsondecode(node.obj_json)[k])) && !can(keys(jsondecode(node.obj_json)[k])) ? (
            length([for bi, br in jsondecode(node.obj_json)[k] : bi if br != null && can(keys(br))]) == 0 ? "false" : format(
              "(%s)",
              join(" || ", [
                for bi, br in jsondecode(node.obj_json)[k] : format("(%s)", local.eb_cel_5["${node.id}/$or/${bi}"])
                if br != null && can(keys(br))
              ])
            )
            ) : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? local.eb_cel_5["${node.id}/${jsonencode(k)}"]
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  eb_cel_3 = {
    for node_id, node in local.eb_nodes_3 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" && jsondecode(node.obj_json)[k] != null && can(length(jsondecode(node.obj_json)[k])) && !can(tostring(jsondecode(node.obj_json)[k])) && !can(keys(jsondecode(node.obj_json)[k])) ? (
            length([for bi, br in jsondecode(node.obj_json)[k] : bi if br != null && can(keys(br))]) == 0 ? "false" : format(
              "(%s)",
              join(" || ", [
                for bi, br in jsondecode(node.obj_json)[k] : format("(%s)", local.eb_cel_4["${node.id}/$or/${bi}"])
                if br != null && can(keys(br))
              ])
            )
            ) : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? local.eb_cel_4["${node.id}/${jsonencode(k)}"]
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  eb_cel_2 = {
    for node_id, node in local.eb_nodes_2 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" && jsondecode(node.obj_json)[k] != null && can(length(jsondecode(node.obj_json)[k])) && !can(tostring(jsondecode(node.obj_json)[k])) && !can(keys(jsondecode(node.obj_json)[k])) ? (
            length([for bi, br in jsondecode(node.obj_json)[k] : bi if br != null && can(keys(br))]) == 0 ? "false" : format(
              "(%s)",
              join(" || ", [
                for bi, br in jsondecode(node.obj_json)[k] : format("(%s)", local.eb_cel_3["${node.id}/$or/${bi}"])
                if br != null && can(keys(br))
              ])
            )
            ) : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? local.eb_cel_3["${node.id}/${jsonencode(k)}"]
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  eb_cel_1 = {
    for node_id, node in local.eb_nodes_1 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" && jsondecode(node.obj_json)[k] != null && can(length(jsondecode(node.obj_json)[k])) && !can(tostring(jsondecode(node.obj_json)[k])) && !can(keys(jsondecode(node.obj_json)[k])) ? (
            length([for bi, br in jsondecode(node.obj_json)[k] : bi if br != null && can(keys(br))]) == 0 ? "false" : format(
              "(%s)",
              join(" || ", [
                for bi, br in jsondecode(node.obj_json)[k] : format("(%s)", local.eb_cel_2["${node.id}/$or/${bi}"])
                if br != null && can(keys(br))
              ])
            )
            ) : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? local.eb_cel_2["${node.id}/${jsonencode(k)}"]
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  eb_cel_0 = {
    for node_id, node in local.eb_nodes_0 : node_id => (
      length(keys(jsondecode(node.obj_json))) == 0 ? "true" : join(" && ", [
        for k in sort(keys(jsondecode(node.obj_json))) : (
          k == "$or" && jsondecode(node.obj_json)[k] != null && can(length(jsondecode(node.obj_json)[k])) && !can(tostring(jsondecode(node.obj_json)[k])) && !can(keys(jsondecode(node.obj_json)[k])) ? (
            length([for bi, br in jsondecode(node.obj_json)[k] : bi if br != null && can(keys(br))]) == 0 ? "false" : format(
              "(%s)",
              join(" || ", [
                for bi, br in jsondecode(node.obj_json)[k] : format("(%s)", local.eb_cel_1["${node.id}/$or/${bi}"])
                if br != null && can(keys(br))
              ])
            )
            ) : (
            jsondecode(node.obj_json)[k] != null && can(keys(jsondecode(node.obj_json)[k]))
            ? local.eb_cel_1["${node.id}/${jsonencode(k)}"]
            : lookup(local.eb_leaf_cel, "${node.id}/${jsonencode(k)}", "false")
          )
        )
      ])
    )
  }

  compiled_cel_expressions = {
    for r_name, r in var.rules : r_name => (
      lookup(local.eb_cel_0, r_name, "") != "" ? local.eb_cel_0[r_name] : "true"
    )
  }

  rule_targets_flat = flatten([
    for r_name, r in var.rules : [
      for t in r.targets : {
        key                           = "${r_name}:${t.id}"
        rule_name                     = r_name
        target_id                     = t.id
        event_bus_name                = r.event_bus_name
        enabled                       = r.enabled
        cel_match                     = local.compiled_cel_expressions[r_name]
        type                          = t.type
        uri                           = t.uri
        enable_aws_envelope_transform = t.enable_aws_envelope_transform
        dlq_topic                     = t.dlq_topic
        max_retry_attempts            = max(1, min(100, t.max_retry_attempts))
        pipeline_id                   = trim(substr("${var.name_prefix}-eb-${replace(lower(r_name), "/[^a-z0-9-]/", "-")}-${replace(lower(t.id), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
        enrollment_id                 = trim(substr("${var.name_prefix}-enr-${replace(lower(r_name), "/[^a-z0-9-]/", "-")}-${replace(lower(t.id), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      }
    ]
  ])

  rule_targets_by_key = {
    for item in local.rule_targets_flat : item.key => item
    if contains(keys(local.eventarc_buses), item.event_bus_name)
  }

  aws_envelope_transform_template = <<-EOT
    {
      "version": "0",
      "id": message.id,
      "detail-type": message.attributes.ebdetailtype,
      "source": message.source,
      "time": message.time,
      "detail": message.data
    }
  EOT

  archive_topic_name = trim(substr("${var.name_prefix}-eb-archive", 0, 63), "-")

  message_bus_ids = merge(
    {
      for bus_name, bus in google_eventarc_message_bus.bus : bus_name => bus.id
    },
    {
      for bus_name, topic in google_pubsub_topic.hybrid_bus : bus_name => topic.id
    },
  )

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  audit_services = length(var.audit_config_services) > 0 ? var.audit_config_services : concat(
    ["eventarc.googleapis.com", "eventarcpublishing.googleapis.com"],
    length(local.pubsub_hybrid_buses) > 0 || var.enable_gcs_archive ? ["pubsub.googleapis.com"] : [],
  )

  provisioned_resource_ids = merge(
    {
      for bus_name, bus in google_eventarc_message_bus.bus : "message_bus_${replace(bus_name, "/[^a-zA-Z0-9_]/", "_")}" => bus.id
    },
    {
      for bus_name, t in google_pubsub_topic.hybrid_bus : "pubsub_bus_${replace(bus_name, "/[^a-zA-Z0-9_]/", "_")}" => t.id
    },
    {
      for key, p in google_eventarc_pipeline.target : "pipeline_${replace(key, "/[^a-zA-Z0-9_]/", "_")}" => p.id
    },
    {
      for key, e in google_eventarc_enrollment.rule_target : "enrollment_${replace(key, "/[^a-zA-Z0-9_]/", "_")}" => e.id
    },
    var.enable_gcs_archive ? {
      archive_pubsub_topic = google_pubsub_topic.archive[0].id
    } : {},
  )

  extra_env_vars = merge(
    {
      EVENTBRIDGE_BACKEND_MODE = var.backend_profile == "pubsub" ? "pubsub_hybrid" : replace(var.backend_profile, "-", "_")
      MAX_PUT_EVENTS_BYTES     = tostring(var.max_put_events_bytes)
      DEFAULT_MESSAGE_BUS      = contains(keys(local.eventarc_buses), "default") ? local.eventarc_buses["default"].bus_id : "eb-default"
      EB_BUSES_JSON            = jsonencode([for k, v in var.event_buses : { name = k, messageBus = contains(keys(local.eventarc_buses), k) ? local.eventarc_buses[k].bus_id : local.pubsub_hybrid_buses[k].pubsub_name }])
      EB_RULES_JSON            = jsonencode([for r_name, r in var.rules : { name = r_name, eventBusName = r.event_bus_name, eventPatternJson = r.event_pattern_json, state = r.enabled ? "ENABLED" : "DISABLED" }])
    },
    var.enable_gcs_archive ? {
      EB_ARCHIVE_TOPIC = "projects/${var.project_id}/topics/${local.archive_topic_name}"
    } : {},
  )

  eventarc_cmek_key_names      = toset(compact(concat([for _, b in local.eventarc_buses : b.effective_kms], [var.cmek_kms_key_id])))
  pubsub_cmek_key_names        = toset(compact(concat([for _, b in local.pubsub_hybrid_buses : b.effective_kms], [var.cmek_kms_key_id])))
  service_agent_project_number = var.enable_cmek_service_agent_iam ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  eventarc_service_agent       = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-eventarc.iam.gserviceaccount.com" : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null
}
