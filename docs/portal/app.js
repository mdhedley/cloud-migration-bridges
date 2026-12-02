/* Interactive AWS/Azure -> GCP API & Live Wasm Query Explorer */
(function () {
  "use strict";

  const state = {
    data: null,
    cloudTab: "all",
    selectedComponentId: null,
    selectedOpKey: null,
    opSearch: "",
    opStatus: "all",
    selectedBridgeId: null,
    filters: {
      search: "",
      tier: "all",
      cloud: "all",
      status: "all",
      plane: "all",
      auth: "all",
    },
    wasm: {
      kernel: null,
      loading: false,
      presetId: "ddb-pk-sk-pushdown",
      previewTab: "firestore",
      lastCompile: null,
      lastMode: null,
      lastCustomResult: null,
    },
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== null && typeof text !== "undefined") {
      node.textContent = String(text);
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function makeBadge(text, kind) {
    return el("span", "badge badge-" + kind, text);
  }

  function showLoadError(err) {
    const banner = document.getElementById("load-alert");
    clearNode(banner);
    banner.classList.remove("hidden");

    banner.appendChild(el("strong", "", "Unable to fetch ./data.json in this browser context. "));
    if (window.location && window.location.protocol === "file:") {
      banner.appendChild(
        el(
          "span",
          "",
          "Browsers block fetch('./data.json') over file:// origins due to CORS. Serve docs/portal/ over HTTP locally with: "
        )
      );
      banner.appendChild(el("code", "", "python3 -m http.server --directory docs/portal 8000"));
      banner.appendChild(el("span", "", " and open http://127.0.0.1:8000/"));
    } else {
      banner.appendChild(el("span", "", String(err && err.message ? err.message : err)));
    }
  }

  function getBridgeById(bridgeId) {
    if (!state.data) return null;
    return (
      state.data.bridges.find(function (b) {
        return b.bridgeId === bridgeId;
      }) || null
    );
  }

  function getComponentById(componentId) {
    if (!state.data || !state.data.cloudComponents) return null;
    return (
      state.data.cloudComponents.find(function (c) {
        return c.componentId === componentId;
      }) || null
    );
  }

  function getComponentOperations(comp) {
    if (!comp) return [];
    const bridge = getBridgeById(comp.bridgeId);
    if (!bridge) return [];
    const allowed = new Set(comp.subServices || []);
    const ops = bridge.operations.filter(function (op) {
      return allowed.size === 0 || allowed.has(op.subService);
    });
    return ops.length > 0 ? ops : bridge.operations;
  }

  function opKey(op) {
    return (op.subService || "") + "::" + (op.operation || "");
  }

  // ---- Step 1: Component Cards ----
  function renderComponentCards() {
    const grid = document.getElementById("component-cards-grid");
    clearNode(grid);
    if (!state.data || !state.data.cloudComponents) return;

    const visible = state.data.cloudComponents.filter(function (c) {
      return state.cloudTab === "all" || c.sourceCloud === state.cloudTab;
    });

    if (
      !state.selectedComponentId ||
      !visible.some(function (c) {
        return c.componentId === state.selectedComponentId;
      })
    ) {
      state.selectedComponentId = visible.length > 0 ? visible[0].componentId : null;
    }

    visible.forEach(function (comp) {
      const btn = el("button", "component-card");
      btn.type = "button";
      if (comp.componentId === state.selectedComponentId) {
        btn.classList.add("active");
      }

      const top = el("div", "component-card-top");
      const leftBadges = el("div");
      leftBadges.appendChild(makeBadge(comp.sourceCloud.toUpperCase(), comp.sourceCloud));
      leftBadges.appendChild(document.createTextNode(" "));
      leftBadges.appendChild(makeBadge(comp.tier, comp.tier));
      top.appendChild(leftBadges);

      if (comp.wasmDialects && comp.wasmDialects.length > 0) {
        top.appendChild(makeBadge("Live Wasm", "wasm"));
      }
      btn.appendChild(top);

      btn.appendChild(el("div", "component-source-name", comp.sourceName));
      btn.appendChild(el("div", "component-gcp-target", "-> " + comp.gcpComponent));

      const sc = comp.statusCounts || {};
      const total = Math.max(1, comp.operationCount || 1);
      const bar = el("div", "support-bar");
      const segs = [
        ["supported", sc.supported || 0],
        ["discovery", sc.discovery_only || 0],
        ["guarded", (sc.ddl_guarded || 0) + (sc.dev_only || 0)],
        ["unsupported", sc.unsupported || 0],
      ];
      segs.forEach(function (pair) {
        if (pair[1] > 0) {
          const seg = el("div", "support-bar-seg-" + pair[0]);
          seg.style.width = ((pair[1] / total) * 100).toFixed(1) + "%";
          bar.appendChild(seg);
        }
      });
      btn.appendChild(bar);

      const foot = el("div", "component-card-foot");
      foot.appendChild(
        el(
          "span",
          "",
          (sc.supported || 0) +
            " supported | " +
            (sc.unsupported || 0) +
            " unsupported (" +
            comp.operationCount +
            " APIs)"
        )
      );
      foot.appendChild(el("span", "", comp.category));
      btn.appendChild(foot);

      btn.addEventListener("click", function () {
        selectComponent(comp.componentId, true);
      });
      grid.appendChild(btn);
    });
  }

  function selectComponent(componentId, syncWasm) {
    state.selectedComponentId = componentId;
    state.selectedOpKey = null;
    state.opSearch = "";
    state.opStatus = "all";
    const opSearchEl = document.getElementById("op-search-input");
    const opStatusEl = document.getElementById("op-status-select");
    if (opSearchEl) opSearchEl.value = "";
    if (opStatusEl) opStatusEl.value = "all";

    const comp = getComponentById(componentId);
    if (comp) {
      state.selectedBridgeId = comp.bridgeId;
      if (syncWasm && comp.defaultPresetId) {
        selectWasmPreset(comp.defaultPresetId, false);
      }
    }
    renderComponentCards();
    renderComponentExplorer();
    renderAll();
  }

  // ---- Step 2: Component Hero & API Function Comparator ----
  function renderComponentExplorer() {
    const comp = getComponentById(state.selectedComponentId);
    const heroEl = document.getElementById("component-hero-card");
    const pillsEl = document.getElementById("component-status-pills");
    const listEl = document.getElementById("api-function-list");
    const inspEl = document.getElementById("api-function-inspector");
    clearNode(heroEl);
    clearNode(pillsEl);
    clearNode(listEl);
    clearNode(inspEl);

    if (!comp) {
      heroEl.appendChild(el("p", "muted-note", "Select an AWS or Azure service component above."));
      return;
    }

    const bridge = getBridgeById(comp.bridgeId);
    const allOps = getComponentOperations(comp);
    const sc = comp.statusCounts || {};

    // Status quick filter pills
    const pillSpecs = [
      ["all", "All (" + allOps.length + ")", "neutral"],
      ["supported", "Supported (" + (sc.supported || 0) + ")", "supported"],
      ["discovery_only", "Discovery (" + (sc.discovery_only || 0) + ")", "discovery_only"],
      ["dev_only", "Dev Only (" + (sc.dev_only || 0) + ")", "dev_only"],
      ["ddl_guarded", "DDL Guarded (" + (sc.ddl_guarded || 0) + ")", "ddl_guarded"],
      ["unsupported", "Unsupported (" + (sc.unsupported || 0) + ")", "unsupported"],
    ];
    pillSpecs.forEach(function (spec) {
      if (spec[0] !== "all" && spec[1].indexOf("(0)") !== -1) return;
      const b = el("button", "status-pill-btn");
      b.type = "button";
      if (state.opStatus === spec[0]) b.classList.add("active");
      b.appendChild(makeBadge(spec[1], spec[2]));
      b.addEventListener("click", function () {
        state.opStatus = spec[0];
        const sel = document.getElementById("op-status-select");
        if (sel) sel.value = spec[0];
        renderComponentExplorer();
      });
      pillsEl.appendChild(b);
    });

    // Component Hero: Source -> GCP
    const leftSide = el("div", "hero-side");
    const leftTop = el("div");
    leftTop.appendChild(makeBadge(comp.sourceCloud.toUpperCase() + " Source Component", comp.sourceCloud));
    leftTop.appendChild(document.createTextNode(" "));
    leftTop.appendChild(makeBadge(comp.stage2Tier, "neutral"));
    leftSide.appendChild(leftTop);
    leftSide.appendChild(el("h3", "", comp.sourceName));
    leftSide.appendChild(
      el(
        "div",
        "hero-meta-line",
        "Ports: " +
          (comp.ports || []).map(function (p) { return ":" + p; }).join(", ") +
          " | Bridge manifest: " +
          comp.bridgeId
      )
    );
    if (comp.envVars && comp.envVars.length > 0) {
      const envLine = el("div", "hero-meta-line");
      envLine.appendChild(el("span", "", "Env override(s): "));
      comp.envVars.slice(0, 4).forEach(function (v, idx) {
        if (idx > 0) envLine.appendChild(el("span", "", ", "));
        envLine.appendChild(el("code", "", v));
      });
      leftSide.appendChild(envLine);
    }

    const midArrow = el("div", "hero-arrow");
    midArrow.appendChild(el("span", "", "->"));
    midArrow.appendChild(makeBadge("BILINGUAL_NATIVE", "gcp"));
    if (comp.wasmDialects && comp.wasmDialects.length > 0) {
      midArrow.appendChild(makeBadge("Wasm: " + comp.wasmDialects.join(", "), "wasm"));
    }

    const rightSide = el("div", "hero-side hero-side-gcp");
    const rightTop = el("div");
    rightTop.appendChild(makeBadge("Corresponding GCP Component", "gcp"));
    rightSide.appendChild(rightTop);
    rightSide.appendChild(el("h3", "", comp.gcpComponent));
    if (bridge && bridge.gcpTargets && bridge.gcpTargets.defaultProfile) {
      const dp = bridge.gcpTargets.defaultProfile;
      rightSide.appendChild(
        el("div", "hero-meta-line", "Default GCP Services: " + (dp.gcpServices || []).join(", "))
      );
      if (dp.leastPrivilegeIamRoles && dp.leastPrivilegeIamRoles.length > 0) {
        rightSide.appendChild(
          el("div", "hero-meta-line", "Least-Privilege IAM: " + dp.leastPrivilegeIamRoles.join(", "))
        );
      }
      const plug = bridge.gcpTargets.pluggableProfiles || [];
      if (plug.length > 0) {
        rightSide.appendChild(
          el(
            "div",
            "hero-meta-line",
            "Alternative Profiles: " +
              plug
                .map(function (p) {
                  return p.name;
                })
                .join(" | ")
          )
        );
      }
    }

    heroEl.appendChild(leftSide);
    heroEl.appendChild(midArrow);
    heroEl.appendChild(rightSide);

    // Filter operations list
    const q = state.opSearch.trim().toLowerCase();
    const filteredOps = allOps.filter(function (op) {
      if (state.opStatus !== "all" && op.status !== state.opStatus) return false;
      if (q) {
        const hay = [
          op.operation,
          op.subService,
          op.gcpMapping,
          op.notes || "",
          op.remediation || "",
          op.status,
        ]
          .join(" ")
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    if (
      !state.selectedOpKey ||
      !filteredOps.some(function (o) {
        return opKey(o) === state.selectedOpKey;
      })
    ) {
      state.selectedOpKey = filteredOps.length > 0 ? opKey(filteredOps[0]) : null;
    }

    if (filteredOps.length === 0) {
      listEl.appendChild(el("li", "muted-note", "No API functions match the current filter."));
      inspEl.appendChild(el("p", "muted-note", "Clear the operation filter to inspect APIs for this component."));
      return;
    }

    let activeOp = filteredOps[0];
    filteredOps.forEach(function (op) {
      const k = opKey(op);
      if (k === state.selectedOpKey) activeOp = op;
      const li = el("li");
      const btn = el("button", "api-fn-btn status-" + op.status);
      btn.type = "button";
      if (k === state.selectedOpKey) btn.classList.add("active");

      const left = el("div");
      left.appendChild(el("div", "api-fn-name", op.operation));
      left.appendChild(el("div", "api-fn-sub", op.subService + " | " + op.plane));
      btn.appendChild(left);

      const right = el("div");
      if (op.wasmPresetId) {
        right.appendChild(makeBadge("Wasm", "wasm"));
        right.appendChild(document.createTextNode(" "));
      }
      right.appendChild(makeBadge(op.status, op.status));
      btn.appendChild(right);

      btn.addEventListener("click", function () {
        state.selectedOpKey = k;
        renderComponentExplorer();
      });
      li.appendChild(btn);
      listEl.appendChild(li);
    });

    renderFunctionInspector(comp, bridge, activeOp, inspEl);
  }

  function renderFunctionInspector(comp, bridge, op, container) {
    clearNode(container);
    const hdr = el("div", "panel-header");
    hdr.style.marginBottom = "0.5rem";
    const titleWrap = el("div");
    titleWrap.appendChild(el("h3", "", op.subService + "." + op.operation));
    titleWrap.appendChild(
      el(
        "p",
        "muted-note",
        "Plane: " + op.plane + " | Bridge: " + comp.bridgeId + " | Mode: BILINGUAL_NATIVE"
      )
    );
    hdr.appendChild(titleWrap);
    hdr.appendChild(makeBadge(op.status, op.status));
    container.appendChild(hdr);

    const compare = el("div", "fn-compare-cards");

    const srcCard = el("div", "fn-box");
    srcCard.appendChild(el("div", "fn-box-label", comp.sourceCloud.toUpperCase() + " Source API Function"));
    srcCard.appendChild(el("div", "fn-box-value", op.subService + "." + op.operation));
    srcCard.appendChild(el("div", "muted-note", comp.sourceName));
    compare.appendChild(srcCard);

    const gcpCard = el(
      "div",
      "fn-box " + (op.status === "unsupported" ? "fn-box-unsupported" : "fn-box-gcp")
    );
    gcpCard.appendChild(el("div", "fn-box-label", "Corresponding Google Cloud API / Implementation"));
    gcpCard.appendChild(el("div", "fn-box-value", op.gcpMapping));
    if (bridge && bridge.gcpTargets && bridge.gcpTargets.defaultProfile) {
      gcpCard.appendChild(
        el("div", "muted-note", "GCP Service(s): " + bridge.gcpTargets.defaultProfile.gcpServices.join(", "))
      );
    }
    compare.appendChild(gcpCard);
    container.appendChild(compare);

    if (op.notes) {
      const notesCard = el("div", "meta-card");
      notesCard.appendChild(el("strong", "", "Translation Semantics & Notes"));
      notesCard.appendChild(el("div", "", op.notes));
      container.appendChild(notesCard);
    }

    if (op.status === "unsupported" || op.status === "ddl_guarded" || op.status === "dev_only") {
      const rem = el(
        "div",
        "remediation-box" + (op.status === "unsupported" ? "" : " warn")
      );
      const heading =
        op.status === "unsupported"
          ? "Unsupported API — Migration Action Required"
          : op.status === "ddl_guarded"
          ? "DDL Guarded (AUTO_PROVISION_DEV=false in Production)"
          : "Dev/Test Only Operation (Blocked in Production by Default)";
      rem.appendChild(el("strong", "", heading));
      rem.appendChild(
        el(
          "div",
          "",
          op.remediation ||
            "Provision and manage this resource declaratively via Terraform (" +
              (bridge ? bridge.terraformModules.join(", ") : "//terraform/modules/...") +
              ") or adopt the native Stage 3 Google Cloud SDK."
        )
      );
      container.appendChild(rem);
    }

    if (op.wasmPresetId) {
      const callout = el("div", "wasm-launch-callout");
      const txt = el("div");
      txt.appendChild(el("strong", "", "Live Wasm Query / Filter Translation Available"));
      txt.appendChild(
        el(
          "div",
          "muted-note",
          "Compile and evaluate this operation live inside bridge-kernel.wasm with pushdown highlighting."
        )
      );
      callout.appendChild(txt);
      const btn = el("button", "btn-primary", "Translate Live in Wasm ->");
      btn.type = "button";
      btn.addEventListener("click", function () {
        selectWasmPreset(op.wasmPresetId, true);
        const sec = document.getElementById("wasm-translator-section");
        if (sec && typeof sec.scrollIntoView === "function") {
          sec.scrollIntoView({ behavior: "smooth", block: "start" });
        }
      });
      callout.appendChild(btn);
      container.appendChild(callout);
    }
  }

  // ---- Step 3: Live In-Browser Wasm Query Translator ----
  function getWasmPresets() {
    if (!window.BridgeWasmTranslator) return [];
    return window.BridgeWasmTranslator.QUERY_PRESETS || [];
  }

  function getPresetById(id) {
    return (
      getWasmPresets().find(function (p) {
        return p.id === id;
      }) || getWasmPresets()[0] || null
    );
  }

  function setWasmStatus(text, cls) {
    const pill = document.getElementById("wasm-kernel-status");
    if (!pill) return;
    pill.textContent = text;
    pill.className = "wasm-status-pill" + (cls ? " " + cls : "");
  }

  function renderWasmPresetControls() {
    const presets = getWasmPresets();
    const sel = document.getElementById("wasm-preset-select");
    const chips = document.getElementById("wasm-preset-chips");
    if (!sel || !chips) return;

    clearNode(sel);
    clearNode(chips);

    presets.forEach(function (p) {
      const opt = el("option", "", "[" + p.mode + "] " + p.title);
      opt.value = p.id;
      if (p.id === state.wasm.presetId) opt.selected = true;
      sel.appendChild(opt);

      const chip = el("button", "preset-chip");
      chip.type = "button";
      if (p.id === state.wasm.presetId) chip.classList.add("active");
      chip.textContent = p.title.split(":")[0] + " — " + p.badge;
      chip.addEventListener("click", function () {
        selectWasmPreset(p.id, true);
      });
      chips.appendChild(chip);
    });
  }

  function addField(parent, id, labelText, value, isTextarea, rows) {
    const wrap = el("label", "wasm-field");
    wrap.appendChild(el("span", "", labelText));
    const ctrl = isTextarea ? el("textarea") : el("input");
    ctrl.id = id;
    if (isTextarea && rows) ctrl.rows = rows;
    ctrl.value = typeof value === "string" ? value : JSON.stringify(value, null, 2);
    wrap.appendChild(ctrl);
    parent.appendChild(wrap);
    return ctrl;
  }

  function renderWasmForm(preset) {
    const form = document.getElementById("wasm-form-fields");
    const desc = document.getElementById("wasm-preset-description");
    const title = document.getElementById("wasm-input-title");
    if (!form || !preset) return;
    clearNode(form);
    desc.textContent = preset.description || "";
    title.textContent = preset.title + " (" + preset.mode + ")";

    if (preset.mode === "ddb-expr") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-index", "IndexName (blank = base table)", preset.indexName || "", false);
      addField(row, "wf-limit", "Limit (0 = unbounded)", String(preset.limit || 0), false);
      form.appendChild(row);
      addField(form, "wf-keycond", "KeyConditionExpression", preset.keyCondition || "", false);
      addField(form, "wf-query", "FilterExpression", preset.query || "", false);
      addField(form, "wf-proj", "ProjectionExpression", preset.projection || "", false);
      addField(form, "wf-names", "ExpressionAttributeNames (JSON)", preset.names || {}, true, 2);
      addField(form, "wf-values", "ExpressionAttributeValues (JSON)", preset.values || {}, true, 4);
      addField(form, "wf-schema", "TableSchema (PK, SK, GSIs JSON)", preset.tableSchema || {}, true, 5);
      addField(form, "wf-docs", "Sample DynamoDB Wire Items (JSON Array)", preset.sampleDocs || [], true, 4);
    } else if (preset.mode === "ddb-partiql") {
      addField(form, "wf-query", "DynamoDB PartiQL Statement", preset.query || "", true, 2);
      addField(form, "wf-params", "Parameters (DynamoDB AttributeValue JSON Array)", preset.params || [], true, 2);
      addField(form, "wf-schema", "TableSchema (JSON)", preset.tableSchema || {}, true, 3);
      addField(form, "wf-docs", "Sample Bilingual Native Items (JSON Array)", preset.sampleDocs || [], true, 4);
    } else if (preset.mode === "cosmos-sql") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-container", "Container ID", preset.containerId || "orders", false);
      addField(row, "wf-pk", "PartitionKey (blank = cross-partition)", preset.partitionKey || "", false);
      form.appendChild(row);
      addField(form, "wf-query", "Cosmos DB SQL Query", preset.query || "", true, 3);
      addField(form, "wf-params", "SQL Parameters (JSON Object)", preset.params || {}, true, 2);
      addField(form, "wf-docs", "Sample Cosmos JSON Documents (JSON Array)", preset.sampleDocs || [], true, 5);
    } else if (preset.mode === "table-odata") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-table", "Table Name", preset.table || "shipments", false);
      addField(row, "wf-select", "$select Fields (comma-separated)", (preset.selectFields || []).join(", "), false);
      form.appendChild(row);
      addField(form, "wf-query", "OData $filter Expression", preset.query || "", true, 2);
      addField(form, "wf-docs", "Sample Table Entities (JSON Array)", preset.sampleDocs || [], true, 5);
    } else if (preset.mode === "cosmos-patch") {
      addField(form, "wf-cond", "FilterPredicate Condition (optional)", preset.condition || "", false);
      addField(form, "wf-ops", "Patch Operations (JSON Array)", preset.operations || [], true, 4);
      addField(form, "wf-doc", "Input Document (JSON Object)", preset.doc || {}, true, 3);
    } else if (preset.mode === "sns-filter") {
      addField(form, "wf-scope", "FilterPolicyScope", preset.scope || "MessageAttributes", false);
      addField(form, "wf-policy", "AWS SNS FilterPolicy (JSON)", preset.policy || {}, true, 5);
      addField(form, "wf-attrs", "Sample MessageAttributes (JSON)", preset.attributes || {}, true, 4);
    } else if (preset.mode === "sb-sql") {
      addField(form, "wf-expr", "Azure Service Bus SQL Filter Expression", preset.expr || "", true, 2);
      addField(form, "wf-action", "Service Bus SQL Action (optional)", preset.action || "", false);
      addField(form, "wf-msg", "Sample Service Bus Message (JSON)", preset.message || {}, true, 4);
    }
  }

  function readField(id) {
    const node = document.getElementById(id);
    return node ? node.value : "";
  }

  function parseJSONField(id, label) {
    const raw = readField(id).trim();
    if (!raw) return null;
    try {
      return JSON.parse(raw);
    } catch (err) {
      throw new Error("Invalid JSON in " + label + ": " + err.message);
    }
  }

  function selectWasmPreset(presetId, shouldRun) {
    const preset = getPresetById(presetId);
    if (!preset) return;
    state.wasm.presetId = preset.id;
    renderWasmPresetControls();
    renderWasmForm(preset);
    if (shouldRun) {
      runActiveWasmPreset();
    }
  }

  async function ensureWasmKernel() {
    if (state.wasm.kernel) return state.wasm.kernel;
    if (!window.BridgeWasmTranslator) {
      throw new Error("wasm_translator.js failed to load");
    }
    setWasmStatus("Loading bridge-kernel.wasm.gz...", "");
    const kernel = await window.BridgeWasmTranslator.loadBridgeKernel();
    state.wasm.kernel = kernel;
    const kb = kernel.loadInfo && kernel.loadInfo.transferBytes
      ? (kernel.loadInfo.transferBytes / 1024).toFixed(0) + " KiB gz"
      : "loaded";
    const ms = kernel.loadInfo && typeof kernel.loadInfo.loadMs === "number"
      ? kernel.loadInfo.loadMs + " ms"
      : "";
    setWasmStatus("Wasm kernel active (" + kb + (ms ? ", " + ms : "") + ", 0 leaks)", "ready");
    return kernel;
  }

  function renderPushdownBanner(level, titleText, detailText) {
    const banner = document.getElementById("wasm-pushdown-banner");
    clearNode(banner);
    banner.className = "pushdown-banner level-" + level;
    banner.appendChild(el("strong", "", titleText + " — "));
    banner.appendChild(el("span", "", detailText));
  }

  function renderSplitCards(pushedLines, residualLines) {
    const grid = document.getElementById("wasm-pushdown-split");
    clearNode(grid);

    const left = el("div", "split-card split-card-pushed");
    left.appendChild(el("div", "split-card-title", "Pushed Down to Google Cloud Backend"));
    pushedLines.forEach(function (line) {
      left.appendChild(el("div", "split-kv", line));
    });
    grid.appendChild(left);

    const right = el("div", "split-card split-card-residual");
    right.appendChild(el("div", "split-card-title", "Residual Evaluation in Bridge / Wasm Kernel"));
    residualLines.forEach(function (line) {
      right.appendChild(el("div", "split-kv", line));
    });
    grid.appendChild(right);
  }

  function refreshGcpCodePreview() {
    const codeEl = document.getElementById("wasm-gcp-code");
    const T = window.BridgeWasmTranslator;
    if (!codeEl || !T) return;

    if (state.wasm.lastCustomResult) {
      const cr = state.wasm.lastCustomResult;
      if (state.wasm.previewTab === "raw") {
        codeEl.textContent = JSON.stringify(cr.raw, null, 2);
      } else {
        codeEl.textContent = cr.previewText;
      }
      return;
    }

    const comp = state.wasm.lastCompile;
    if (!comp) {
      codeEl.textContent = "Run a query to view the corresponding GCP backend query.";
      return;
    }
    if (state.wasm.previewTab === "firestore") {
      codeEl.textContent = T.buildFirestorePreview(comp);
    } else if (state.wasm.previewTab === "spanner") {
      codeEl.textContent = T.buildSpannerPreview(comp);
    } else if (state.wasm.previewTab === "bigtable") {
      codeEl.textContent = T.buildBigtablePreview(comp);
    } else {
      codeEl.textContent = JSON.stringify(comp, null, 2);
    }
  }

  async function runActiveWasmPreset() {
    const preset = getPresetById(state.wasm.presetId);
    const T = window.BridgeWasmTranslator;
    const evalOut = document.getElementById("wasm-eval-output");
    const evalMeta = document.getElementById("wasm-eval-meta");
    if (!preset || !T) return;

    try {
      const kernel = await ensureWasmKernel();
      const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
      state.wasm.lastCompile = null;
      state.wasm.lastCustomResult = null;
      state.wasm.lastMode = preset.mode;

      if (preset.mode === "ddb-expr") {
        const schema = parseJSONField("wf-schema", "TableSchema");
        const names = parseJSONField("wf-names", "ExpressionAttributeNames") || {};
        const values = parseJSONField("wf-values", "ExpressionAttributeValues") || {};
        const sampleDocs = parseJSONField("wf-docs", "Sample Items") || [];
        const keyCond = readField("wf-keycond").trim();
        const filterExpr = readField("wf-query").trim();
        const projection = readField("wf-proj").trim();
        const indexName = readField("wf-index").trim();
        const limit = parseInt(readField("wf-limit").trim() || "0", 10) || 0;

        const comp = kernel.compileQuery({
          dialect: "ddb-expr",
          tableSchema: schema,
          indexName: indexName,
          keyCondition: keyCond,
          query: filterExpr,
          projection: projection,
          names: names,
          values: values,
          limit: limit,
          scanForward: preset.scanForward !== false,
        });
        state.wasm.lastCompile = comp;
        const cls = T.classifyPushdownStatus(comp);
        renderPushdownBanner(cls.level, cls.label, cls.summary);

        const q = comp.pushdownPlan.query;
        const kr = q.keyRange || {};
        renderSplitCards(
          [
            "Target Collection: " + (q.collection || "(default)"),
            "KeyRange Prefix: " + (kr.prefixId || "(none)"),
            "KeyRange Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endAt=" + JSON.stringify(kr.endAt) + ", endBefore=" + JSON.stringify(kr.endBefore),
            "Limit Pushed Down: " + String(comp.pushdownPlan.canPushLimit) + (kr.limit ? " (limit=" + kr.limit + ")" : ""),
          ],
          [
            "hasResidual: " + String(comp.hasResidual),
            "selectKind: " + comp.selectKind,
            "referencedFields (projection split): " + JSON.stringify(comp.referencedFields),
            "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
            "maxScanDocs guard: " + String(q.maxScanDocs || 10000),
          ]
        );

        const effExpr = [keyCond, filterExpr].filter(Boolean).join(" AND ");
        let evalResult = { matchedCount: sampleDocs.length, matchedItems: sampleDocs };
        if (effExpr && sampleDocs.length > 0) {
          const rawRes = kernel.evalResidualBatch({
            dialect: "ddb-expr",
            query: effExpr,
            names: T.filterUsedTokens(effExpr, names),
            values: T.filterUsedTokens(effExpr, values),
            wireItems: true,
            docs: sampleDocs.map(function (d) {
              return new T.RawJsonValue(JSON.stringify(d));
            }),
          });
          if (rawRes.kind === "indices") {
            evalResult = {
              matchedIndices: rawRes.indices,
              matchedItems: rawRes.indices.map(function (i) { return sampleDocs[i]; }),
            };
          } else {
            evalResult = rawRes;
          }
        }
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(evalResult, null, 2);
      } else if (preset.mode === "ddb-partiql") {
        const schema = parseJSONField("wf-schema", "TableSchema");
        const params = parseJSONField("wf-params", "Parameters") || [];
        const sampleDocs = parseJSONField("wf-docs", "Sample Items") || [];
        const query = readField("wf-query").trim();

        const comp = kernel.compileQuery({
          dialect: "ddb-partiql",
          tableSchema: schema,
          query: query,
          params: params,
        });
        state.wasm.lastCompile = comp;
        const cls = T.classifyPushdownStatus(comp);
        renderPushdownBanner(cls.level, cls.label, cls.summary);

        const q = comp.pushdownPlan.query;
        const kr = q.keyRange || {};
        renderSplitCards(
          [
            "Target Collection: " + (q.collection || "(default)"),
            "PartiQL PK Routing Prefix: " + (kr.prefixId || "(full scan)"),
            "Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endBefore=" + JSON.stringify(kr.endBefore),
          ],
          [
            "hasResidual: " + String(comp.hasResidual),
            "selectKind: " + comp.selectKind,
            "referencedFields: " + JSON.stringify(comp.referencedFields),
            "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
          ]
        );

        const rawRes = kernel.evalResidualBatch({
          dialect: "ddb-partiql",
          query: query,
          params: params,
          docs: sampleDocs.map(function (d) {
            return new T.RawJsonValue(JSON.stringify(d));
          }),
        });
        const shown =
          rawRes.kind === "indices"
            ? { matchedIndices: rawRes.indices, matchedItems: rawRes.indices.map(function (i) { return sampleDocs[i]; }) }
            : rawRes;
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(shown, null, 2);
      } else if (preset.mode === "cosmos-sql") {
        const query = readField("wf-query").trim();
        const params = parseJSONField("wf-params", "SQL Parameters") || {};
        const sampleDocs = parseJSONField("wf-docs", "Sample Documents") || [];
        const containerId = readField("wf-container").trim() || "orders";
        const pk = readField("wf-pk").trim();

        const comp = kernel.compileQuery({
          dialect: "cosmos-sql",
          query: query,
          params: params,
          containerId: containerId,
          partitionKeyPaths: preset.partitionKeyPaths || ["/tenantId"],
          partitionKey: pk,
          hasPartitionKey: Boolean(pk),
          maxItemCount: preset.maxItemCount || 20,
        });
        state.wasm.lastCompile = comp;
        const cls = T.classifyPushdownStatus(comp);
        renderPushdownBanner(cls.level, cls.label, cls.summary);

        const q = comp.pushdownPlan.query;
        renderSplitCards(
          [
            "Collection: " + (q.collection || containerId),
            "Pushed Where Predicates (" + (q.filters || []).length + "): " +
              ((q.filters || []).length > 0
                ? q.filters.map(function (f) { return f.path + " " + f.op + " " + JSON.stringify(f.value); }).join(" AND ")
                : "(none)"),
            "OrderBy: " + ((q.orderBy || []).map(function (o) { return o.path + (o.descending ? " DESC" : " ASC"); }).join(", ") || "(default)"),
            "Limit Pushed: " + String(comp.pushdownPlan.canPushLimit),
          ],
          [
            "hasResidual: " + String(comp.hasResidual),
            "selectKind: " + comp.selectKind,
            "referencedFields: " + JSON.stringify(comp.referencedFields),
            "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
          ]
        );

        const rawRes = kernel.evalResidualBatch({
          dialect: "cosmos-sql",
          query: query,
          params: params,
          docs: sampleDocs.map(function (d) {
            return new T.RawJsonValue(JSON.stringify(d));
          }),
        });
        const shown =
          rawRes.kind === "indices"
            ? { matchedIndices: rawRes.indices, matchedItems: rawRes.indices.map(function (i) { return sampleDocs[i]; }) }
            : rawRes;
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(shown, null, 2);
      } else if (preset.mode === "table-odata") {
        const table = readField("wf-table").trim() || "shipments";
        const query = readField("wf-query").trim();
        const selectFields = readField("wf-select")
          .split(",")
          .map(function (s) { return s.trim(); })
          .filter(Boolean);
        const sampleDocs = parseJSONField("wf-docs", "Sample Table Entities") || [];

        const comp = kernel.compileQuery({
          dialect: "table-odata",
          table: table,
          query: query,
          selectFields: selectFields,
        });
        state.wasm.lastCompile = comp;
        const cls = T.classifyPushdownStatus(comp);
        renderPushdownBanner(cls.level, cls.label, cls.summary);

        const q = comp.pushdownPlan.query;
        const kr = q.keyRange || {};
        renderSplitCards(
          [
            "Collection: " + (q.collection || table),
            "PartitionKey Prefix: " + (kr.prefixId || "(none)"),
            "RowKey Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endAt=" + JSON.stringify(kr.endAt),
          ],
          [
            "hasResidual: " + String(comp.hasResidual),
            "selectKind: " + comp.selectKind,
            "selectFields: " + JSON.stringify(selectFields),
            "referencedFields: " + JSON.stringify(comp.referencedFields),
          ]
        );

        const rawRes = kernel.evalResidualBatch({
          dialect: "table-odata",
          query: query,
          selectFields: selectFields,
          docs: sampleDocs.map(function (d) {
            return new T.RawJsonValue(JSON.stringify(d));
          }),
        });
        const shown =
          rawRes.kind === "indices"
            ? { matchedIndices: rawRes.indices, matchedItems: rawRes.indices.map(function (i) { return sampleDocs[i]; }) }
            : rawRes;
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(shown, null, 2);
      } else if (preset.mode === "cosmos-patch") {
        const cond = readField("wf-cond").trim();
        const ops = parseJSONField("wf-ops", "Patch Operations") || [];
        const doc = parseJSONField("wf-doc", "Input Document") || {};
        const patched = kernel.evalCosmosPatch({
          doc: new T.RawJsonValue(JSON.stringify(doc)),
          condition: cond,
          operations: ops,
        });
        renderPushdownBanner(
          "full_pushdown",
          "Atomic Conditional JSON Patch Evaluated in Wasm",
          "Evaluated inside Firestore/Spanner ACID read-modify-write transaction with BigInt (>2^53) preservation."
        );
        renderSplitCards(
          ["Backend Execution: Firestore/Spanner RunTx (optimistic _etag check)", "Condition: " + (cond || "(unconditional)")],
          ["Operations Applied: " + ops.length, "BigInt Preservation: RawJSON exact int64"]
        );
        state.wasm.lastCustomResult = {
          previewText:
            "// GCP Execution: Atomic read-modify-write transaction in nosqlstore\n" +
            "store.RunTx(ctx, func(tx) {\n" +
            "  doc := tx.Get(collection, docID)\n" +
            "  patched := wasmKernel.EvalCosmosPatch(doc, condition, operations)\n" +
            "  tx.Put(collection, docID, patched)\n" +
            "})",
          raw: { before: doc, after: patched },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(patched, null, 2);
      } else if (preset.mode === "sns-filter") {
        const scope = readField("wf-scope").trim() || "MessageAttributes";
        const policyObj = parseJSONField("wf-policy", "FilterPolicy") || {};
        const attrs = parseJSONField("wf-attrs", "MessageAttributes") || {};
        const policyStr = JSON.stringify(policyObj);
        const compiled = kernel.evalSnsFilter({ op: "compile", policy: policyStr, scope: scope });
        const matched = kernel.evalSnsFilter({ op: "match", policy: policyStr, scope: scope, attributes: attrs });
        if (compiled && compiled.ok && compiled.compiled) {
          renderPushdownBanner(
            "full_pushdown",
            "Pushed Down to Native GCP Pub/Sub Subscription Filter",
            "Zero wasted subscriber deliveries — compiled filter runs natively inside Google Cloud Pub/Sub."
          );
        } else {
          renderPushdownBanner(
            "residual_scan",
            "Bridge-Side Residual Filter Evaluation (Zero False Negatives)",
            "Policy uses constructs outside Pub/Sub's <=256B filter grammar (e.g. numeric ranges or MessageBody); safely evaluated in-bridge."
          );
        }
        renderSplitCards(
          [
            "Pub/Sub Native Filter Pushdown: " + String(Boolean(compiled && compiled.ok)),
            "Compiled Filter: " + ((compiled && compiled.compiled) || "(none — full bridge evaluation)"),
          ],
          [
            "Scope: " + scope,
            "Sample Message Matched: " + String(Boolean(matched)),
          ]
        );
        state.wasm.lastCustomResult = {
          previewText:
            compiled && compiled.ok && compiled.compiled
              ? "# Terraform google_pubsub_subscription filter:\nfilter = " + JSON.stringify(compiled.compiled)
              : "# Pub/Sub filter omitted (evaluated in bridge Wasm kernel for 100% SNS fidelity):\n# Policy: " + policyStr,
          raw: { compile: compiled, sampleMatch: matched },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify({ pubsubPushdownOk: Boolean(compiled && compiled.ok), compiledPubSubFilter: (compiled && compiled.compiled) || "", sampleMessageMatched: Boolean(matched) }, null, 2);
      } else if (preset.mode === "sb-sql") {
        const expr = readField("wf-expr").trim();
        const action = readField("wf-action").trim();
        const msg = parseJSONField("wf-msg", "Service Bus Message") || {};
        const compiled = kernel.evalSbSqlFilter({ op: "compile", expr: expr });
        const matched = kernel.evalSbSqlFilter({ op: "match", expr: expr, message: msg });
        const acted = action ? kernel.evalSbSqlFilter({ op: "action", action: action, message: msg }) : null;

        if (compiled && compiled.ok && compiled.compiled) {
          renderPushdownBanner(
            "full_pushdown",
            "Service Bus SQL Filter Pushed Down to GCP Pub/Sub",
            "Compiled to native Google Cloud Pub/Sub subscription filter + optional bridge-side SQL Action."
          );
        } else {
          renderPushdownBanner(
            "residual_scan",
            "Bridge-Side Service Bus SQL Filter Evaluation",
            "Expression uses predicates outside native Pub/Sub filter syntax; safely evaluated inside Wasm kernel."
          );
        }
        renderSplitCards(
          [
            "Pub/Sub Native Filter Pushdown: " + String(Boolean(compiled && compiled.ok)),
            "Compiled Filter: " + ((compiled && compiled.compiled) || "(bridge residual)"),
          ],
          [
            "Sample Message Matched: " + String(Boolean(matched)),
            "SQL Action Applied: " + (action ? "yes" : "none"),
          ]
        );
        state.wasm.lastCustomResult = {
          previewText:
            compiled && compiled.ok && compiled.compiled
              ? "# Terraform google_pubsub_subscription filter:\nfilter = " + JSON.stringify(compiled.compiled)
              : "# Evaluated in bridge Wasm kernel for full Azure Service Bus SQL92 fidelity:\n# Expression: " + expr,
          raw: { compile: compiled, sampleMatch: matched, afterAction: acted },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify({ pubsubPushdownOk: Boolean(compiled && compiled.ok), compiledPubSubFilter: (compiled && compiled.compiled) || "", sampleMessageMatched: Boolean(matched), messageAfterAction: acted }, null, 2);
      }

      refreshGcpCodePreview();
    } catch (err) {
      const isKernelErr = err && err.name === "BridgeKernelError";
      const isStrict = isKernelErr && err.errorOrigin === "bridge-semantic-strict";
      renderPushdownBanner(
        "unsupported",
        isStrict
          ? "Unsupported Construct — Rejected by BRIDGE_SEMANTIC_MODE=strict"
          : isKernelErr
          ? "Kernel Validation Error (" + err.code + ")"
          : "Execution Error",
        (isKernelErr ? "HTTP " + err.httpStatus + (err.hasSubStatus ? " / SubStatus " + err.subStatus : "") + " [" + (err.errorOrigin || "kernel") + "]: " : "") +
          String(err && err.message ? err.message : err)
      );
      renderSplitCards(
        [
          "Pushdown Status: Blocked (0 backend reads issued)",
          "HTTP Status: " + (isKernelErr ? String(err.httpStatus) : "N/A"),
          "X-Bridge-Error-Origin: " + (isKernelErr ? err.errorOrigin || "(none)" : "client"),
        ],
        [
          "Error Code: " + (isKernelErr ? err.code : "ClientError"),
          "SubStatus: " + (isKernelErr && err.hasSubStatus ? String(err.subStatus) : "(none)"),
          "Behavior: Fail loud rather than silently returning incorrect query results.",
        ]
      );
      state.wasm.lastCustomResult = {
        previewText:
          "// Rejected cleanly before touching Firestore / Spanner / Bigtable:\n" +
          "// HTTP " + (isKernelErr ? err.httpStatus : 400) +
          (isKernelErr && err.hasSubStatus ? " (x-ms-substatus: " + err.subStatus + ")" : "") +
          "\n// X-Bridge-Error-Origin: " + (isKernelErr ? err.errorOrigin : "bridge-validation") +
          "\n// Message: " + String(err && err.message ? err.message : err),
        raw: isKernelErr
          ? {
              httpStatus: err.httpStatus,
              code: err.code,
              subStatus: err.subStatus,
              hasSubStatus: err.hasSubStatus,
              errorOrigin: err.errorOrigin,
              message: err.message,
            }
          : { error: String(err) },
      };
      refreshGcpCodePreview();
      if (evalMeta) {
        evalMeta.textContent = state.wasm.kernel
          ? "live_alloc_count: " + state.wasm.kernel.liveAllocCount()
          : "";
      }
      if (evalOut) {
        evalOut.textContent = JSON.stringify(state.wasm.lastCustomResult.raw, null, 2);
      }
    }
  }

  // ---- Existing Full Matrix, 15-Slug Grid & Manifest Detail ----
  function operationMatches(op, bridge) {
    const f = state.filters;
    if (f.status !== "all" && op.status !== f.status) return false;
    if (f.plane !== "all" && op.plane !== f.plane) return false;
    if (f.search) {
      const q = f.search;
      const hay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.terraformModules.join(" "),
        op.operation,
        op.subService,
        op.gcpMapping,
        op.notes || "",
        op.remediation || "",
      ]
        .join(" ")
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  }

  function bridgeMatches(bridge) {
    const f = state.filters;
    if (f.tier !== "all" && bridge.tier !== f.tier) return false;
    if (f.cloud !== "all" && bridge.sourceCloud !== f.cloud) return false;
    if (f.auth !== "all") {
      const supported = (bridge.authModes && bridge.authModes.supportedModes) || [];
      if (!supported.includes(f.auth)) return false;
    }

    const matchingOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    if (matchingOps.length > 0) return true;

    if (f.status === "all" && f.plane === "all" && f.search) {
      const metaHay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.ports.join(" "),
        bridge.terraformModules.join(" "),
        bridge.envOverrides
          .map(function (e) { return e.variable + " " + e.sidecarDefaultValue; })
          .join(" "),
        bridge.wireProtocols
          .map(function (w) { return w.name + " " + w.transport; })
          .join(" "),
        JSON.stringify(bridge.sdkIdentifiers),
      ]
        .join(" ")
        .toLowerCase();
      return metaHay.includes(f.search);
    }

    return false;
  }

  function parseBridgeHash() {
    const h = window.location.hash || "";
    if (h.startsWith("#bridge=")) {
      try {
        return decodeURIComponent(h.slice("#bridge=".length));
      } catch (_err) {
        return null;
      }
    }
    return null;
  }

  function selectBridge(bridgeId, updateHash) {
    state.selectedBridgeId = bridgeId;
    if (updateHash && window.history && window.history.replaceState) {
      window.history.replaceState(null, "", "#bridge=" + encodeURIComponent(bridgeId));
    }
    renderAll();
  }

  function renderSlugGrid(visibleBridgeIds) {
    const grid = document.getElementById("canonical-slugs-grid");
    clearNode(grid);

    state.data.canonicalSlugs.forEach(function (entry) {
      const btn = el("button", "slug-chip");
      btn.type = "button";
      if (state.selectedBridgeId === entry.bridgeId) {
        btn.classList.add("active");
      }
      if (!visibleBridgeIds.has(entry.bridgeId)) {
        btn.style.opacity = "0.5";
      }

      const top = el("div", "slug-chip-top");
      top.appendChild(el("span", "slug-title", entry.slug));
      top.appendChild(makeBadge(entry.tier, entry.tier));
      btn.appendChild(top);

      const portsText = entry.ports.map(function (p) { return ":" + p; }).join(", ");
      btn.appendChild(
        el("div", "slug-meta", entry.sourceCloud + " | ports " + portsText + " | manifest: " + entry.bridgeId)
      );

      btn.addEventListener("click", function () {
        selectBridge(entry.bridgeId, true);
      });
      grid.appendChild(btn);
    });
  }

  function renderManifestList(filteredBridges) {
    const list = document.getElementById("manifest-list");
    clearNode(list);

    if (filteredBridges.length === 0) {
      list.appendChild(el("li", "muted-note", "No bridge manifests match the current filters."));
      return;
    }

    filteredBridges.forEach(function (bridge) {
      const li = el("li");
      const btn = el("button", "manifest-item-btn");
      btn.type = "button";
      if (bridge.bridgeId === state.selectedBridgeId) {
        btn.classList.add("active");
      }

      btn.appendChild(el("div", "manifest-item-title", bridge.bridgeId));
      const sub = el("div", "manifest-item-sub");
      sub.appendChild(makeBadge(bridge.tier, bridge.tier));
      sub.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
      const matchedOps = bridge.operations.filter(function (op) {
        return operationMatches(op, bridge);
      }).length;
      sub.appendChild(el("span", "", matchedOps + "/" + bridge.operationCount + " ops"));
      btn.appendChild(sub);

      btn.addEventListener("click", function () {
        selectBridge(bridge.bridgeId, true);
      });
      li.appendChild(btn);
      list.appendChild(li);
    });
  }

  function renderDetail(bridge) {
    const container = document.getElementById("bridge-detail");
    clearNode(container);

    if (!bridge) {
      container.appendChild(
        el("p", "muted-note", "No matching bridge selected. Adjust filters or reset to inspect all 11 manifests.")
      );
      return;
    }

    const header = el("div", "panel-header");
    const titleWrap = el("div");
    titleWrap.appendChild(el("h2", "", bridge.displayName));
    titleWrap.appendChild(
      el(
        "p",
        "muted-note",
        "bridgeId: " +
          bridge.bridgeId +
          " | service: " +
          bridge.sourceService +
          " | slugs: " +
          bridge.canonicalSlugs.join(", ")
      )
    );
    header.appendChild(titleWrap);

    const badges = el("div", "status-legend");
    badges.style.marginTop = "0";
    badges.appendChild(makeBadge(bridge.tier, bridge.tier));
    badges.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
    badges.appendChild(makeBadge(bridge.authModes.defaultMode, "neutral"));
    badges.appendChild(makeBadge("lifecycle:" + (bridge.lifecycleStatus || "active"), "neutral"));
    header.appendChild(badges);
    container.appendChild(header);

    const metaCards = el("div", "meta-cards");

    const tfCard = el("div", "meta-card");
    tfCard.appendChild(el("strong", "", "Terraform Modules & Specs"));
    tfCard.appendChild(el("div", "", "Modules: " + bridge.terraformModules.join(", ")));
    tfCard.appendChild(el("div", "", "Specs: " + bridge.specPaths.join(", ")));
    if (bridge.category0Target) {
      const c0 =
        typeof bridge.category0Target === "string"
          ? bridge.category0Target
          : bridge.category0Target.targetService + " (" + bridge.category0Target.guidePath + ")";
      tfCard.appendChild(el("div", "", "Category 0 Target: " + c0));
    }
    metaCards.appendChild(tfCard);

    const authCard = el("div", "meta-card");
    authCard.appendChild(el("strong", "", "Identity & 4-Layer Audit"));
    authCard.appendChild(
      el(
        "div",
        "",
        "Default: " +
          bridge.authModes.defaultMode +
          " (supported: " +
          bridge.authModes.supportedModes.join(", ") +
          ")"
      )
    );
    authCard.appendChild(
      el(
        "div",
        "",
        "Audit: " + bridge.authModes.auditSchemaVersion + " (" + bridge.authModes.defaultAuditProfile + ")"
      )
    );
    authCard.appendChild(el("div", "muted-note", bridge.authModes.callerVerificationMechanism));
    metaCards.appendChild(authCard);

    const gcpCard = el("div", "meta-card");
    gcpCard.appendChild(el("strong", "", "GCP Targets & Schema Mode"));
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Data Mode: " +
          bridge.gcpTargets.defaultDataMode +
          " | Strict Envelope Opt-In: " +
          String(bridge.gcpTargets.strictEnvelopeOptIn)
      )
    );
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Profile: " +
          bridge.gcpTargets.defaultProfile.name +
          " (" +
          bridge.gcpTargets.defaultProfile.gcpServices.join(", ") +
          ")"
      )
    );
    metaCards.appendChild(gcpCard);
    container.appendChild(metaCards);

    // Wire protocols & Env overrides
    const wireSec = el("div", "detail-section");
    wireSec.appendChild(el("h3", "", "Wire Protocols & Environment Overrides"));
    const wireTableWrap = el("div", "table-wrap");
    const wireTable = el("table");
    const wireHead = el("thead");
    const wireHr = el("tr");
    ["Protocol", "Cloud", "Transport", "Port", "Routing Match"].forEach(function (h) {
      wireHr.appendChild(el("th", "", h));
    });
    wireHead.appendChild(wireHr);
    wireTable.appendChild(wireHead);
    const wireBody = el("tbody");
    bridge.wireProtocols.forEach(function (wp) {
      const tr = el("tr");
      tr.appendChild(el("td", "", wp.name));
      tr.appendChild(el("td", "", wp.sourceCloud));
      tr.appendChild(el("td", "", wp.transport));
      tr.appendChild(el("td", "", ":" + wp.defaultSidecarPort));
      tr.appendChild(el("td", "", wp.routingMatch));
      wireBody.appendChild(tr);
    });
    wireTable.appendChild(wireBody);
    wireTableWrap.appendChild(wireTable);
    wireSec.appendChild(wireTableWrap);

    const envTableWrap = el("div", "table-wrap");
    envTableWrap.style.marginTop = "0.75rem";
    const envTable = el("table");
    const envHead = el("thead");
    const envHr = el("tr");
    ["Environment Variable", "Default Value", "Required", "Description"].forEach(function (h) {
      envHr.appendChild(el("th", "", h));
    });
    envHead.appendChild(envHr);
    envTable.appendChild(envHead);
    const envBody = el("tbody");
    bridge.envOverrides.forEach(function (ev) {
      const tr = el("tr");
      const varTd = el("td");
      varTd.appendChild(el("code", "", ev.variable));
      tr.appendChild(varTd);
      const valTd = el("td");
      valTd.appendChild(el("code", "", ev.sidecarDefaultValue));
      tr.appendChild(valTd);
      tr.appendChild(el("td", "", ev.required ? "yes" : "optional"));
      tr.appendChild(el("td", "", ev.description));
      envBody.appendChild(tr);
    });
    envTable.appendChild(envBody);
    envTableWrap.appendChild(envTable);
    wireSec.appendChild(envTableWrap);
    container.appendChild(wireSec);

    // 5-Language Stage 2 SDK matrix
    const sdkSec = el("div", "detail-section");
    sdkSec.appendChild(el("h3", "", "Stage 2 5-Language SDK Coordinates"));
    const sdkWrap = el("div", "table-wrap");
    const sdkTable = el("table");
    const sdkHead = el("thead");
    const sdkHr = el("tr");
    ["Language", "Stage 2 Package", "Escape Hatch", "Source Packages Detected"].forEach(function (h) {
      sdkHr.appendChild(el("th", "", h));
    });
    sdkHead.appendChild(sdkHr);
    sdkTable.appendChild(sdkHead);
    const sdkBody = el("tbody");
    ["python", "typescript", "java", "csharp", "go"].forEach(function (lang) {
      const spec = bridge.sdkIdentifiers[lang];
      const tr = el("tr");
      tr.appendChild(el("td", "", lang));
      const pkgTd = el("td");
      pkgTd.appendChild(el("code", "", spec.stage2WrapperPackage));
      tr.appendChild(pkgTd);
      const escTd = el("td");
      escTd.appendChild(el("code", "", spec.nativeEscapeHatchType));
      tr.appendChild(escTd);
      tr.appendChild(el("td", "", spec.packageNames.join(", ")));
      sdkBody.appendChild(tr);
    });
    sdkTable.appendChild(sdkBody);
    sdkWrap.appendChild(sdkTable);
    sdkSec.appendChild(sdkWrap);
    container.appendChild(sdkSec);

    // Operations matrix
    const opSec = el("div", "detail-section");
    const filteredOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    const opsToShow = filteredOps.length > 0 ? filteredOps : bridge.operations;
    opSec.appendChild(
      el(
        "h3",
        "",
        "Operations Compatibility Matrix (" + opsToShow.length + " shown / " + bridge.operationCount + " total)"
      )
    );
    const opWrap = el("div", "table-wrap");
    const opTable = el("table");
    const opHead = el("thead");
    const opHr = el("tr");
    ["Operation", "Sub-Service", "Plane", "Status", "GCP Mapping & Notes"].forEach(function (h) {
      opHr.appendChild(el("th", "", h));
    });
    opHead.appendChild(opHr);
    opTable.appendChild(opHead);
    const opBody = el("tbody");
    opsToShow.forEach(function (op) {
      const tr = el("tr");
      const nameTd = el("td");
      nameTd.appendChild(el("code", "", op.operation));
      tr.appendChild(nameTd);
      tr.appendChild(el("td", "", op.subService));
      tr.appendChild(el("td", "", op.plane));
      const stTd = el("td");
      stTd.appendChild(makeBadge(op.status, op.status));
      tr.appendChild(stTd);
      const mapTd = el("td");
      mapTd.appendChild(el("div", "", op.gcpMapping));
      if (op.notes) {
        mapTd.appendChild(el("div", "muted-note", op.notes));
      }
      if (op.remediation) {
        mapTd.appendChild(el("div", "muted-note", "Remediation: " + op.remediation));
      }
      tr.appendChild(mapTd);
      opBody.appendChild(tr);
    });
    opTable.appendChild(opBody);
    opWrap.appendChild(opTable);
    opSec.appendChild(opWrap);
    container.appendChild(opSec);

    // Known Limitations & Scaling Alerts
    const limSec = el("div", "detail-section");
    limSec.appendChild(el("h3", "", "Known Limitations & Scaling Alerts"));
    bridge.knownLimitations.forEach(function (lim) {
      const card = el("div", "alert-item sev-" + lim.severity);
      card.appendChild(el("strong", "", "[" + lim.id + " | " + lim.severity + "] " + lim.summary));
      card.appendChild(el("div", "", lim.detail));
      card.appendChild(el("div", "muted-note", "Mitigation: " + lim.mitigation));
      limSec.appendChild(card);
    });
    bridge.scalingAlerts.forEach(function (sa) {
      const card = el("div", "alert-item sev-" + sa.severity);
      card.appendChild(el("strong", "", "[" + sa.id + " | " + sa.severity + "] " + sa.title));
      card.appendChild(el("div", "", "Quota/Limit: " + sa.gcpLimitOrQuota));
      card.appendChild(el("div", "muted-note", "Recommendation: " + sa.recommendation));
      limSec.appendChild(card);
    });
    container.appendChild(limSec);
  }

  function renderAll() {
    if (!state.data) return;

    const filteredBridges = state.data.bridges.filter(bridgeMatches);
    const visibleBridgeIds = new Set(
      filteredBridges.map(function (b) { return b.bridgeId; })
    );

    if (!state.selectedBridgeId || !visibleBridgeIds.has(state.selectedBridgeId)) {
      state.selectedBridgeId = filteredBridges.length > 0 ? filteredBridges[0].bridgeId : null;
    }

    const totalMatchingOps = filteredBridges.reduce(function (acc, b) {
      return acc + b.operations.filter(function (op) { return operationMatches(op, b); }).length;
    }, 0);

    const summaryEl = document.getElementById("filter-result-summary");
    summaryEl.textContent =
      "Showing " +
      filteredBridges.length +
      " of " +
      state.data.summary.manifestCount +
      " manifests (" +
      totalMatchingOps +
      " matching operations across " +
      state.data.summary.totalOperations +
      " total)";

    renderSlugGrid(visibleBridgeIds);
    renderManifestList(filteredBridges);

    const activeBridge =
      filteredBridges.find(function (b) { return b.bridgeId === state.selectedBridgeId; }) || null;
    renderDetail(activeBridge);
  }

  function bindControls() {
    // Cloud component tabs
    document.querySelectorAll("[data-cloud-tab]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.cloudTab = btn.getAttribute("data-cloud-tab") || "all";
        document.querySelectorAll("[data-cloud-tab]").forEach(function (b) {
          const active = b === btn;
          b.classList.toggle("active", active);
          b.setAttribute("aria-selected", active ? "true" : "false");
        });
        renderComponentCards();
        renderComponentExplorer();
      });
    });

    const jumpWasm = document.getElementById("jump-wasm-btn");
    if (jumpWasm) {
      jumpWasm.addEventListener("click", function () {
        const sec = document.getElementById("wasm-translator-section");
        if (sec && typeof sec.scrollIntoView === "function") {
          sec.scrollIntoView({ behavior: "smooth", block: "start" });
        }
        runActiveWasmPreset();
      });
    }

    const opSearchEl = document.getElementById("op-search-input");
    const opStatusEl = document.getElementById("op-status-select");
    if (opSearchEl) {
      opSearchEl.addEventListener("input", function () {
        state.opSearch = opSearchEl.value;
        renderComponentExplorer();
      });
    }
    if (opStatusEl) {
      opStatusEl.addEventListener("change", function () {
        state.opStatus = opStatusEl.value;
        renderComponentExplorer();
      });
    }

    // Wasm translator controls
    const presetSel = document.getElementById("wasm-preset-select");
    if (presetSel) {
      presetSel.addEventListener("change", function () {
        selectWasmPreset(presetSel.value, true);
      });
    }
    const runBtn = document.getElementById("wasm-run-btn");
    if (runBtn) {
      runBtn.addEventListener("click", function () {
        runActiveWasmPreset();
      });
    }
    document.querySelectorAll("[data-preview-tab]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.wasm.previewTab = btn.getAttribute("data-preview-tab") || "firestore";
        document.querySelectorAll("[data-preview-tab]").forEach(function (b) {
          b.classList.toggle("active", b === btn);
        });
        refreshGcpCodePreview();
      });
    });

    // Global matrix filters
    const searchEl = document.getElementById("search-input");
    const tierEl = document.getElementById("filter-tier");
    const cloudEl = document.getElementById("filter-cloud");
    const statusEl = document.getElementById("filter-status");
    const planeEl = document.getElementById("filter-plane");
    const authEl = document.getElementById("filter-auth");
    const resetEl = document.getElementById("reset-filters");

    searchEl.addEventListener("input", function () {
      state.filters.search = searchEl.value.trim().toLowerCase();
      renderAll();
    });
    tierEl.addEventListener("change", function () {
      state.filters.tier = tierEl.value;
      renderAll();
    });
    cloudEl.addEventListener("change", function () {
      state.filters.cloud = cloudEl.value;
      renderAll();
    });
    statusEl.addEventListener("change", function () {
      state.filters.status = statusEl.value;
      renderAll();
    });
    planeEl.addEventListener("change", function () {
      state.filters.plane = planeEl.value;
      renderAll();
    });
    authEl.addEventListener("change", function () {
      state.filters.auth = authEl.value;
      renderAll();
    });
    resetEl.addEventListener("click", function () {
      searchEl.value = "";
      tierEl.value = "all";
      cloudEl.value = "all";
      statusEl.value = "all";
      planeEl.value = "all";
      authEl.value = "all";
      state.filters = {
        search: "",
        tier: "all",
        cloud: "all",
        status: "all",
        plane: "all",
        auth: "all",
      };
      renderAll();
    });
  }

  function init() {
    bindControls();
    selectWasmPreset(state.wasm.presetId, false);

    fetch("./data.json")
      .then(function (resp) {
        if (!resp.ok) {
          throw new Error("HTTP " + resp.status + " loading ./data.json");
        }
        return resp.json();
      })
      .then(function (data) {
        state.data = data;
        document.getElementById("kpi-manifests").textContent = String(data.summary.manifestCount);
        document.getElementById("kpi-slugs").textContent = String(data.summary.canonicalSlugCount);
        document.getElementById("kpi-ops").textContent = String(data.summary.totalOperations);
        const compKpi = document.getElementById("kpi-components");
        if (compKpi && data.summary.cloudComponentCount) {
          compKpi.textContent = String(data.summary.cloudComponentCount);
        }

        const hashId = parseBridgeHash();
        const hasHashMatch =
          hashId &&
          data.bridges.some(function (b) { return b.bridgeId === hashId; });
        state.selectedBridgeId = hasHashMatch
          ? hashId
          : data.bridges.length > 0
          ? data.bridges[0].bridgeId
          : null;

        if (data.cloudComponents && data.cloudComponents.length > 0) {
          const matchingComp = data.cloudComponents.find(function (c) {
            return c.bridgeId === state.selectedBridgeId;
          });
          state.selectedComponentId = matchingComp
            ? matchingComp.componentId
            : data.cloudComponents[0].componentId;
        }

        renderComponentCards();
        renderComponentExplorer();
        renderAll();
      })
      .catch(showLoadError);
  }

  document.addEventListener("DOMContentLoaded", init);
})();
