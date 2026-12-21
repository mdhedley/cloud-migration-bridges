"""Browser-side renderer for the multi-section Documentation Portal.

Emits pure DOM-safe JavaScript (zero innerHTML, outerHTML, eval, or new Function)
that powers the landing page, sticky top navigation, contextual sidebar, hash
routing, copyable/tabbed code snippets, Quickstart Hero Demo guide, 3-Path Auth
guide, 15-Bridge Component Specs, Terraform Module & Entry Point Explorer, and
Day-2 Operations views—while seamlessly integrating the existing API Matrix &
Live Wasm Query Translator as the `#compatibility` view.
"""

from __future__ import annotations

DOCS_PORTAL_JS = r"""
  // ===========================================================================
  // Multi-Section Documentation Portal Shell (Google Cloud / K8s / AWS Style)
  // ===========================================================================
  const NAV_SECTIONS = [
    {
      id: "overview",
      label: "Overview",
      shortLabel: "Overview",
      anchors: [
        { id: "ov-hero", label: "Product Overview" },
        { id: "ov-tracks", label: "Solo Dev vs Enterprise" },
        { id: "ov-glossary", label: "Plain-English Concepts" },
        { id: "ov-stages", label: "3-Stage Migration Model" },
        { id: "ov-capabilities", label: "Core Capabilities" },
        { id: "ov-journeys", label: "Where to Start" },
        { id: "ov-categories", label: "Category 0 vs Tier-1/2" },
      ],
    },
    {
      id: "quickstart",
      label: "Quickstart",
      shortLabel: "Quickstart",
      anchors: [
        { id: "qs-intro", label: "Prerequisites & Paths" },
        { id: "qs-steps", label: "Step-by-Step Guide" },
      ],
    },
    {
      id: "auth",
      label: "Auth & Security",
      shortLabel: "Auth",
      anchors: [
        { id: "auth-picker", label: "Choose Your Auth Path" },
        { id: "auth-matrix", label: "3-Path Comparison" },
        { id: "auth-paths", label: "Step-by-Step Setup" },
        { id: "auth-audit", label: "4-Layer Cloud Audit" },
        { id: "auth-env", label: "Auth & Guardrail Env Vars" },
      ],
    },
    {
      id: "components",
      label: "Components & Specs",
      shortLabel: "Components",
      anchors: [
        { id: "comp-bridges", label: "15 Bridge Specifications" },
        { id: "comp-backends", label: "4-Way NoSQL Backends" },
        { id: "comp-sdks", label: "5-Language Stage 2 SDKs" },
        { id: "comp-compass", label: "bridge-compass CLI" },
      ],
    },
    {
      id: "terraform",
      label: "Terraform",
      shortLabel: "Terraform",
      anchors: [
        { id: "tf-starter", label: "10-Line Solo Starter" },
        { id: "tf-topologies", label: "3 Deployment Topologies" },
        { id: "tf-modules", label: "15 Bridge Modules & Entry Points" },
        { id: "tf-shared", label: "Shared Base (_shared)" },
        { id: "tf-optional", label: "Optional Shared Entry Points" },
      ],
    },
    {
      id: "compatibility",
      label: "API & Wasm Lab",
      shortLabel: "API & Wasm",
      anchors: [
        { id: "component-picker-heading", label: "1. Cloud Component Picker" },
        { id: "api-translator-section", label: "2. API Function Mapping" },
        { id: "wasm-translator-section", label: "3. Live Wasm Query Lab" },
        { id: "matrix-heading", label: "4. Full Compatibility Matrix" },
      ],
    },
    {
      id: "operations",
      label: "Operations",
      shortLabel: "Operations",
      anchors: [
        { id: "ops-lifecycle", label: "Migration & Operations Lifecycle" },
        { id: "ops-agents", label: "Coding Agent Adoption" },
        { id: "ops-errors", label: "Error Origin Diagnostics" },
        { id: "ops-scaling", label: "Scaling & Cloud Physics" },
        { id: "ops-docs", label: "Playbooks & Specs" },
      ],
    },
  ];

  const docsState = {
    activeView: "overview",
    quickstartPath: "live-gcp-hero",
    authPathTab: "path-federated",
    tfTopologyTab: "sidecar_spec",
    tfModuleSlug: "aws-dynamodb",
    tfSharedGroup: "identity-federation",
    compFilterCloud: "all",
    compFilterTier: "all",
    compFilterStage2: "all",
    compSearch: "",
    initialized: false,
  };

  function clearEl(node) {
    clearNode(node);
  }

  function copyToClipboard(text, btn) {
    const done = function () {
      const prev = btn.textContent;
      btn.textContent = "Copied!";
      btn.classList.add("copied");
      setTimeout(function () {
        btn.textContent = prev;
        btn.classList.remove("copied");
      }, 1500);
    };
    if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
      navigator.clipboard.writeText(text).then(done, function () {
        fallbackCopy(text, done);
      });
    } else {
      fallbackCopy(text, done);
    }
  }

  function fallbackCopy(text, onDone) {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "readonly");
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
      onDone();
    } catch (_err) {
      // Clipboard unavailable in restricted browser context
    }
    document.body.removeChild(ta);
  }

  function makeCodeCard(codeText, labelText) {
    const wrap = el("div", "docs-code-card");
    const hdr = el("div", "docs-code-header");
    hdr.appendChild(el("span", "docs-code-label", labelText || "Shell / HCL"));
    const copyBtn = el("button", "docs-copy-btn", "Copy");
    copyBtn.type = "button";
    copyBtn.addEventListener("click", function () {
      copyToClipboard(codeText, copyBtn);
    });
    hdr.appendChild(copyBtn);
    wrap.appendChild(hdr);
    const pre = el("pre", "docs-code-pre", String(codeText || "").trim());
    wrap.appendChild(pre);
    return wrap;
  }

  function makeTabbedCodeCard(tabs) {
    const wrap = el("div", "docs-code-card");
    let activeIdx = 0;
    const hdr = el("div", "docs-code-header docs-code-header-tabs");
    const tabBar = el("div", "docs-code-tabs");
    const copyBtn = el("button", "docs-copy-btn", "Copy");
    copyBtn.type = "button";
    const pre = el("pre", "docs-code-pre", String(tabs[0].code || "").trim());

    const buttons = [];
    tabs.forEach(function (t, idx) {
      const b = el("button", idx === 0 ? "docs-code-tab active" : "docs-code-tab", t.label);
      b.type = "button";
      b.addEventListener("click", function () {
        activeIdx = idx;
        buttons.forEach(function (btn, bi) {
          btn.classList.toggle("active", bi === idx);
        });
        pre.textContent = String(tabs[idx].code || "").trim();
      });
      buttons.push(b);
      tabBar.appendChild(b);
    });

    copyBtn.addEventListener("click", function () {
      copyToClipboard(String(tabs[activeIdx].code || "").trim(), copyBtn);
    });

    hdr.appendChild(tabBar);
    hdr.appendChild(copyBtn);
    wrap.appendChild(hdr);
    wrap.appendChild(pre);
    return wrap;
  }

  function makeCallout(kind, title, text) {
    const box = el("div", "docs-callout docs-callout-" + kind);
    const strong = el("strong", "docs-callout-title", title);
    box.appendChild(strong);
    box.appendChild(el("p", "docs-callout-body", text));
    return box;
  }

  function makeExternalLink(href, label, cls) {
    const a = el("a", cls || "docs-ext-link", label);
    a.href = href;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    return a;
  }

  function makeStepList(steps) {
    const ol = el("ol", "docs-steps-list");
    steps.forEach(function (s) {
      const li = el("li", "docs-step-card");
      const top = el("div", "docs-step-head");
      top.appendChild(el("span", "docs-step-num", "Step " + String(s.number)));
      top.appendChild(el("h3", "docs-step-title", s.title));
      li.appendChild(top);
      if (s.description) {
        li.appendChild(el("p", "docs-step-desc", s.description));
      }
      if (Array.isArray(s.tabs) && s.tabs.length > 0) {
        li.appendChild(makeTabbedCodeCard(s.tabs));
      } else if (s.code) {
        li.appendChild(makeCodeCard(s.code, "Command / Config"));
      }
      if (s.note) {
        li.appendChild(makeCallout("tip", "Tip", s.note));
      }
      ol.appendChild(li);
    });
    return ol;
  }

  function navigateToView(viewId, opts) {
    const valid = NAV_SECTIONS.some(function (s) {
      return s.id === viewId;
    });
    const target = valid ? viewId : "overview";
    docsState.activeView = target;

    NAV_SECTIONS.forEach(function (sec) {
      const viewEl = document.getElementById("view-" + sec.id);
      if (viewEl) {
        viewEl.classList.toggle("hidden", sec.id !== target);
        viewEl.classList.toggle("active", sec.id === target);
      }
    });

    document.querySelectorAll("[data-nav-view]").forEach(function (btn) {
      const isAct = btn.getAttribute("data-nav-view") === target;
      btn.classList.toggle("active", isAct);
      btn.setAttribute("aria-current", isAct ? "page" : "false");
    });

    renderDocsSidebar();

    const options = opts || {};
    if (options.updateHash !== false) {
      const newHash = options.subId ? "#" + target + "/" + options.subId : "#" + target;
      if (window.location.hash !== newHash) {
        try {
          window.history.replaceState(null, "", newHash);
        } catch (_err) {
          window.location.hash = newHash;
        }
      }
    }

    if (options.anchorId) {
      const targetEl = document.getElementById(options.anchorId);
      if (targetEl) {
        setTimeout(function () {
          targetEl.scrollIntoView({ behavior: "smooth", block: "start" });
        }, 20);
        return;
      }
    }
    if (options.scrollTop !== false) {
      window.scrollTo({ top: 0, behavior: "smooth" });
    }
  }

  function openCompatibilityFromDocs(componentId, scrollToWasm) {
    navigateToView("compatibility", {
      subId: componentId || "",
      scrollTop: !scrollToWasm,
    });
    if (componentId && state.data && Array.isArray(state.data.cloudComponents)) {
      const found = state.data.cloudComponents.find(function (c) {
        return c.componentId === componentId;
      });
      if (found) {
        selectComponent(found.componentId, Boolean(scrollToWasm));
      }
    }
    if (scrollToWasm) {
      const wasmSec = document.getElementById("wasm-translator-section");
      if (wasmSec) {
        setTimeout(function () {
          wasmSec.scrollIntoView({ behavior: "smooth", block: "start" });
        }, 40);
      }
    }
  }

  function openTerraformModuleFromDocs(slug) {
    docsState.tfModuleSlug = slug;
    renderTerraformView();
    navigateToView("terraform", { subId: slug, anchorId: "tf-modules" });
  }

  function renderDocsSidebar() {
    const list = document.getElementById("docs-sidebar-nav");
    const sectionTitle = document.getElementById("docs-sidebar-title");
    if (!list) return;
    clearEl(list);

    const activeMeta =
      NAV_SECTIONS.find(function (s) {
        return s.id === docsState.activeView;
      }) || NAV_SECTIONS[0];

    if (sectionTitle) {
      sectionTitle.textContent = activeMeta.label;
    }

    activeMeta.anchors.forEach(function (anc) {
      const li = document.createElement("li");
      const btn = el("button", "docs-side-link", anc.label);
      btn.type = "button";
      btn.addEventListener("click", function () {
        const target = document.getElementById(anc.id);
        if (target) {
          target.scrollIntoView({ behavior: "smooth", block: "start" });
        }
      });
      li.appendChild(btn);
      list.appendChild(li);
    });

    // Quick cross-section jump list below contextual anchors
    const sep = el("li", "docs-side-sep", "All Documentation Sections");
    list.appendChild(sep);
    NAV_SECTIONS.forEach(function (sec) {
      const li = document.createElement("li");
      const btn = el(
        "button",
        sec.id === docsState.activeView ? "docs-side-section active" : "docs-side-section",
        sec.label
      );
      btn.type = "button";
      btn.addEventListener("click", function () {
        navigateToView(sec.id);
      });
      li.appendChild(btn);
      list.appendChild(li);
    });
  }

  // ---- View 1: Overview Landing Page ----
  function renderOverviewView() {
    const container = document.getElementById("view-overview");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const dp = state.data.docsPortal;
    const ov = dp.overview;
    const sum = state.data.summary;

    // Hero
    const hero = el("section", "docs-hero");
    hero.id = "ov-hero";
    hero.appendChild(
      el(
        "p",
        "docs-eyebrow",
        "cloud-migration-bridges " + dp.releaseVersion + " · Open-Source AWS & Azure -> Google Cloud Migration Platform"
      )
    );
    hero.appendChild(
      el("h1", "docs-hero-title", "Migrate AWS & Azure Workloads to Google Cloud Without Initial Code Rewrites")
    );
    hero.appendChild(el("p", "docs-hero-lead", ov.tagline));

    const ctaRow = el("div", "docs-cta-row");
    const ctaQs = el("button", "btn-primary docs-cta-btn", "Start 5-Minute Hero Quickstart ->");
    ctaQs.type = "button";
    ctaQs.addEventListener("click", function () {
      navigateToView("quickstart");
    });
    const ctaLab = el("button", "btn-secondary docs-cta-btn", "Open API & Live Wasm Lab");
    ctaLab.type = "button";
    ctaLab.addEventListener("click", function () {
      navigateToView("compatibility");
    });
    const ctaAuth = el("button", "btn-secondary docs-cta-btn", "Choose Your Auth Path");
    ctaAuth.type = "button";
    ctaAuth.addEventListener("click", function () {
      navigateToView("auth");
    });
    ctaRow.appendChild(ctaQs);
    ctaRow.appendChild(ctaLab);
    ctaRow.appendChild(ctaAuth);
    hero.appendChild(ctaRow);

    // KPI strip
    const kpiGrid = el("div", "docs-kpi-strip");
    const kpis = [
      { val: String(sum.canonicalSlugCount), lbl: "Canonical Bridges (Tier-1 & 2)" },
      { val: String(sum.cloudComponentCount), lbl: "AWS & Azure Services" },
      { val: String(sum.totalOperations), lbl: "Mapped API Operations" },
      { val: String(dp.terraform.moduleCount), lbl: "Terraform Modules" },
      { val: String(dp.components.stage2Ecosystem.totalPackages), lbl: "5-Lang SDK Packages" },
      { val: "1", lbl: "Go 1.24 Wasm Query Kernel" },
    ];
    kpis.forEach(function (k) {
      const card = el("div", "docs-kpi-tile");
      card.appendChild(el("span", "docs-kpi-num", k.val));
      card.appendChild(el("span", "docs-kpi-lbl", k.lbl));
      kpiGrid.appendChild(card);
    });
    hero.appendChild(kpiGrid);
    hero.appendChild(makeCallout("note", "Independent Open-Source Project", ov.disclaimer));
    container.appendChild(hero);

    // Solo Dev vs Enterprise Dual Track
    if (Array.isArray(ov.twoTracks) && ov.twoTracks.length > 0) {
      const trPanel = el("section", "docs-panel");
      trPanel.id = "ov-tracks";
      trPanel.appendChild(el("h2", "docs-section-title", "Built for Solo Fast Starts and Enterprise Scale"));
      trPanel.appendChild(
        el(
          "p",
          "docs-section-lead",
          "Start in minutes on a personal project with zero enterprise boilerplate—then turn on full identity federation, KMS sealing, and locked compliance audit sinks when ready for production."
        )
      );
      const trGrid = el("div", "docs-two-col");
      ov.twoTracks.forEach(function (tr) {
        const card = el("div", "docs-feature-card");
        card.appendChild(
          el("span", tr.id === "track-dev" ? "docs-pill docs-pill-green" : "docs-pill docs-pill-blue", tr.badge)
        );
        card.appendChild(el("h3", "docs-card-title", tr.title));
        card.appendChild(el("p", "docs-card-body", tr.summary));
        const ul = el("ul", "docs-check-list");
        (tr.bullets || []).forEach(function (b) {
          ul.appendChild(el("li", "", b));
        });
        card.appendChild(ul);
        const btn = el("button", "docs-link-btn", tr.ctaLabel + " ->");
        btn.type = "button";
        btn.addEventListener("click", function () {
          navigateToView(tr.targetView);
        });
        card.appendChild(btn);
        trGrid.appendChild(card);
      });
      trPanel.appendChild(trGrid);
      container.appendChild(trPanel);
    }

    // Plain-English Concepts (Approachable Glossary)
    if (Array.isArray(ov.plainEnglishTerms) && ov.plainEnglishTerms.length > 0) {
      const glPanel = el("section", "docs-panel");
      glPanel.id = "ov-glossary";
      glPanel.appendChild(el("h2", "docs-section-title", "Key Concepts in Plain English"));
      const glGrid = el("div", "docs-four-col");
      ov.plainEnglishTerms.forEach(function (t) {
        const card = el("div", "docs-info-card");
        card.appendChild(el("strong", "docs-decision-q", t.term));
        card.appendChild(el("p", "docs-card-body", t.plain));
        glGrid.appendChild(card);
      });
      glPanel.appendChild(glGrid);
      container.appendChild(glPanel);
    }

    // 3-Stage Architecture Diagram
    const stagePanel = el("section", "docs-panel");
    stagePanel.id = "ov-stages";
    stagePanel.appendChild(el("h2", "docs-section-title", "How It Works: The 3-Stage Zero-Re-Migration Architecture"));
    stagePanel.appendChild(
      el(
        "p",
        "docs-section-lead",
        "Every stage writes clean BILINGUAL_NATIVE schemas directly to your live Google Cloud resources so Stage 1 sidecars and Stage 3 native GCP services operate side-by-side with zero ETL."
      )
    );
    const stageGrid = el("div", "docs-stage-grid");
    ov.stages.forEach(function (st, idx) {
      const card = el("div", "docs-stage-card");
      const head = el("div", "docs-stage-head");
      head.appendChild(el("span", "docs-pill docs-pill-blue", st.stage));
      head.appendChild(el("span", "docs-pill docs-pill-neutral", st.badge));
      card.appendChild(head);
      card.appendChild(el("h3", "docs-card-title", st.title));
      card.appendChild(el("p", "docs-card-body", st.summary));
      const ul = el("ul", "docs-check-list");
      st.highlights.forEach(function (h) {
        ul.appendChild(el("li", "", h));
      });
      card.appendChild(ul);
      stageGrid.appendChild(card);
      if (idx < ov.stages.length - 1) {
        stageGrid.appendChild(el("div", "docs-stage-arrow", "->"));
      }
    });
    stagePanel.appendChild(stageGrid);
    const storageBar = el(
      "div",
      "docs-storage-bar",
      "Shared Live Google Cloud Resources (Firestore Enterprise · Cloud Spanner · Cloud Bigtable · Cloud Storage · Cloud Pub/Sub · Eventarc · Secret Manager · Cloud KMS · Vertex AI) — BILINGUAL_NATIVE Schema Contract"
    );
    stagePanel.appendChild(storageBar);
    container.appendChild(stagePanel);

    // Core Capabilities Grid
    const capPanel = el("section", "docs-panel");
    capPanel.id = "ov-capabilities";
    capPanel.appendChild(el("h2", "docs-section-title", "Product Capabilities"));
    capPanel.appendChild(
      el("p", "docs-section-lead", "Explore each pillar of the platform—from wire-protocol bridges and keyless auth to Terraform topologies and live in-browser query translation.")
    );
    const capGrid = el("div", "docs-card-grid");
    ov.capabilityCards.forEach(function (c) {
      const card = el("article", "docs-feature-card");
      card.appendChild(el("span", "docs-pill docs-pill-blue", c.badge));
      card.appendChild(el("h3", "docs-card-title", c.title));
      card.appendChild(el("p", "docs-card-body", c.description));
      const btn = el("button", "docs-link-btn", c.ctaLabel + " ->");
      btn.type = "button";
      btn.addEventListener("click", function () {
        navigateToView(c.targetView);
      });
      card.appendChild(btn);
      capGrid.appendChild(card);
    });
    capPanel.appendChild(capGrid);
    container.appendChild(capPanel);

    // Where to Start (Persona Journeys)
    const jrPanel = el("section", "docs-panel");
    jrPanel.id = "ov-journeys";
    jrPanel.appendChild(el("h2", "docs-section-title", "Where Should I Start?"));
    const jrGrid = el("div", "docs-journey-grid");
    ov.personaJourneys.forEach(function (j) {
      const card = el("div", "docs-journey-card");
      card.appendChild(el("strong", "docs-journey-role", j.persona));
      card.appendChild(el("p", "docs-card-body", j.goal));
      const btn = el("button", "docs-link-btn", j.ctaLabel + " ->");
      btn.type = "button";
      btn.addEventListener("click", function () {
        navigateToView(j.targetView);
      });
      card.appendChild(btn);
      jrGrid.appendChild(card);
    });
    jrPanel.appendChild(jrGrid);
    container.appendChild(jrPanel);

    // Category 0 vs Tier-1 vs Tier-2
    const catPanel = el("section", "docs-panel");
    catPanel.id = "ov-categories";
    catPanel.appendChild(el("h2", "docs-section-title", "When to Use a Bridge: Category 0 vs Tier-1 vs Tier-2"));
    const tblWrap = el("div", "table-scroll");
    const tbl = el("table", "docs-table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    ["Category", "Source -> GCP Examples", "Recommended Action"].forEach(function (h) {
      hr.appendChild(el("th", "", h));
    });
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    ov.categoryDecision.forEach(function (row) {
      const tr = document.createElement("tr");
      tr.appendChild(el("td", "docs-td-strong", row.category));
      tr.appendChild(el("td", "", row.examples));
      tr.appendChild(el("td", "", row.guidance));
      tbody.appendChild(tr);
    });
    tbl.appendChild(tbody);
    tblWrap.appendChild(tbl);
    catPanel.appendChild(tblWrap);
    container.appendChild(catPanel);
  }

  // ---- View 2: Quickstart (Hero Demo + Local + Cloud Run) ----
  function renderQuickstartView() {
    const container = document.getElementById("view-quickstart");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const qs = state.data.docsPortal.quickstart;

    const introPanel = el("section", "docs-panel");
    introPanel.id = "qs-intro";
    introPanel.appendChild(el("p", "docs-eyebrow", "GETTING STARTED · HERO DEMO QUICK WIN"));
    introPanel.appendChild(el("h1", "docs-page-title", "Quickstart: Run Unmodified AWS & Azure Apps on Google Cloud"));
    introPanel.appendChild(el("p", "docs-section-lead", qs.intro));

    const preBox = el("div", "docs-callout docs-callout-note");
    preBox.appendChild(el("strong", "docs-callout-title", "Prerequisites"));
    const preUl = el("ul", "docs-check-list");
    qs.prerequisites.forEach(function (p) {
      preUl.appendChild(el("li", "", p));
    });
    preBox.appendChild(preUl);
    introPanel.appendChild(preBox);

    // Path selector tabs
    const pathTabs = el("div", "docs-pill-tabs");
    qs.paths.forEach(function (path) {
      const btn = el(
        "button",
        path.id === docsState.quickstartPath ? "docs-pill-tab active" : "docs-pill-tab",
        path.title
      );
      btn.type = "button";
      btn.addEventListener("click", function () {
        docsState.quickstartPath = path.id;
        renderQuickstartView();
      });
      pathTabs.appendChild(btn);
    });
    introPanel.appendChild(pathTabs);
    container.appendChild(introPanel);

    const activePath =
      qs.paths.find(function (p) {
        return p.id === docsState.quickstartPath;
      }) || qs.paths[0];

    const stepsPanel = el("section", "docs-panel");
    stepsPanel.id = "qs-steps";
    const head = el("div", "docs-panel-head");
    head.appendChild(el("h2", "docs-section-title", activePath.title));
    head.appendChild(el("span", "docs-pill docs-pill-green", activePath.badge));
    stepsPanel.appendChild(head);
    stepsPanel.appendChild(el("p", "docs-section-lead", activePath.summary));
    stepsPanel.appendChild(makeStepList(activePath.steps));

    const nextRow = el("div", "docs-next-row");
    const toAuth = el("button", "btn-primary", "Next: Configure Production Auth ->");
    toAuth.type = "button";
    toAuth.addEventListener("click", function () {
      navigateToView("auth");
    });
    const toLab = el("button", "btn-secondary", "Try Your Own Queries in the Wasm Lab");
    toLab.type = "button";
    toLab.addEventListener("click", function () {
      openCompatibilityFromDocs("aws-dynamodb", true);
    });
    nextRow.appendChild(toAuth);
    nextRow.appendChild(toLab);
    stepsPanel.appendChild(nextRow);
    container.appendChild(stepsPanel);
  }

  // ---- View 3: Auth & Security (3 Auth Paths Step-by-Step) ----
  function renderAuthView() {
    const container = document.getElementById("view-auth");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const auth = state.data.docsPortal.auth;

    // Header + Quick Scenario Picker
    const pickPanel = el("section", "docs-panel");
    pickPanel.id = "auth-picker";
    pickPanel.appendChild(el("p", "docs-eyebrow", "SECURITY & IDENTITY · 3 AUTH PATHS"));
    pickPanel.appendChild(el("h1", "docs-page-title", "Authentication & Identity: Choosing and Configuring the 3 Auth Paths"));
    pickPanel.appendChild(el("p", "docs-section-lead", auth.intro));
    if (auth.approachabilityNote) {
      pickPanel.appendChild(makeCallout("tip", "New to the platform or building a solo project?", auth.approachabilityNote));
    }
    pickPanel.appendChild(
      makeCallout(
        "important",
        "Fail-Closed Enterprise Defaults",
        "Every bridge defaults to AUTH_MODE=FEDERATED_PRINCIPAL and rejects unknown AUTH_MODE values, multi-Authorization header smuggling, and non-loopback WORKLOAD_PASSTHROUGH bindings at both terraform plan and Go startup."
      )
    );

    const qGrid = el("div", "docs-card-grid");
    auth.quickPicker.forEach(function (qp) {
      const card = el("div", "docs-decision-card");
      card.appendChild(el("strong", "docs-decision-q", qp.question));
      card.appendChild(el("p", "docs-card-body", qp.answer));
      const btn = el("button", "docs-link-btn", "Jump to Step-by-Step Setup ->");
      btn.type = "button";
      btn.addEventListener("click", function () {
        docsState.authPathTab = qp.pathId;
        renderAuthView();
        const elTarget = document.getElementById("auth-paths");
        if (elTarget) elTarget.scrollIntoView({ behavior: "smooth", block: "start" });
      });
      card.appendChild(btn);
      qGrid.appendChild(card);
    });
    pickPanel.appendChild(qGrid);
    container.appendChild(pickPanel);

    // 3-Path Comparison Matrix
    const matPanel = el("section", "docs-panel");
    matPanel.id = "auth-matrix";
    matPanel.appendChild(el("h2", "docs-section-title", "Side-by-Side Comparison of All 3 Auth Paths"));
    const wrap = el("div", "table-scroll");
    const tbl = el("table", "docs-table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    ["AUTH_MODE", "Best For", "Caller Verification", "Outbound GCP Identity", "Allowed Topologies"].forEach(function (h) {
      hr.appendChild(el("th", "", h));
    });
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    auth.decisionMatrix.forEach(function (row) {
      const tr = document.createElement("tr");
      const tdMode = document.createElement("td");
      tdMode.appendChild(el("code", "docs-code-inline", row.mode));
      tdMode.appendChild(document.createElement("br"));
      tdMode.appendChild(el("span", "docs-pill docs-pill-blue", row.badge));
      tr.appendChild(tdMode);
      tr.appendChild(el("td", "", row.bestFor));
      tr.appendChild(el("td", "", row.callerCredential));
      tr.appendChild(el("td", "", row.gcpIdentity));
      tr.appendChild(el("td", "", row.allowedTopologies));
      tbody.appendChild(tr);
    });
    tbl.appendChild(tbody);
    wrap.appendChild(tbl);
    matPanel.appendChild(wrap);
    container.appendChild(matPanel);

    // Step-by-Step Path Tabs
    const pathPanel = el("section", "docs-panel");
    pathPanel.id = "auth-paths";
    pathPanel.appendChild(el("h2", "docs-section-title", "Step-by-Step Configuration Guide"));
    const tabRow = el("div", "docs-pill-tabs");
    auth.paths.forEach(function (p) {
      const btn = el(
        "button",
        p.id === docsState.authPathTab ? "docs-pill-tab active" : "docs-pill-tab",
        p.mode + " (" + p.badge + ")"
      );
      btn.type = "button";
      btn.addEventListener("click", function () {
        docsState.authPathTab = p.id;
        renderAuthView();
      });
      tabRow.appendChild(btn);
    });
    pathPanel.appendChild(tabRow);

    const activeAuth =
      auth.paths.find(function (p) {
        return p.id === docsState.authPathTab;
      }) || auth.paths[0];

    const head = el("div", "docs-panel-head");
    head.appendChild(el("h3", "docs-sub-title", activeAuth.title));
    head.appendChild(el("span", "docs-pill docs-pill-blue", activeAuth.badge));
    pathPanel.appendChild(head);
    pathPanel.appendChild(el("p", "docs-section-lead", activeAuth.summary));

    // Visual request flow strip
    const flowBox = el("div", "docs-flow-strip");
    activeAuth.flowSteps.forEach(function (fs, idx) {
      const item = el("div", "docs-flow-step");
      item.appendChild(el("span", "docs-step-num", String(idx + 1)));
      item.appendChild(el("p", "", fs));
      flowBox.appendChild(item);
    });
    pathPanel.appendChild(flowBox);

    if (Array.isArray(activeAuth.poolChoice) && activeAuth.poolChoice.length > 0) {
      const pcTitle = el("h4", "docs-mini-title", "Choosing Between Workforce Identity Pool vs Workload Identity Pool");
      pathPanel.appendChild(pcTitle);
      const pcGrid = el("div", "docs-two-col");
      activeAuth.poolChoice.forEach(function (pc) {
        const card = el("div", "docs-info-card");
        card.appendChild(el("strong", "", pc.option));
        card.appendChild(el("p", "docs-muted-sm", "Scope: " + pc.scope));
        card.appendChild(el("p", "docs-card-body", pc.when));
        const varLine = el("p", "docs-muted-sm", "Terraform input: ");
        varLine.appendChild(el("code", "docs-code-inline", pc.tfVar));
        card.appendChild(varLine);
        pcGrid.appendChild(card);
      });
      pathPanel.appendChild(pcGrid);
    }

    pathPanel.appendChild(makeStepList(activeAuth.steps));
    container.appendChild(pathPanel);

    // 4-Layer Cloud Audit Logs
    const auditPanel = el("section", "docs-panel");
    auditPanel.id = "auth-audit";
    auditPanel.appendChild(el("h2", "docs-section-title", "4-Layer Non-Repudiable Cloud Audit Attribution"));
    const aGrid = el("div", "docs-four-col");
    auth.auditLayers.forEach(function (al) {
      const card = el("div", "docs-info-card");
      card.appendChild(el("span", "docs-pill docs-pill-green", al.layer));
      card.appendChild(el("h3", "docs-card-title", al.name));
      card.appendChild(el("p", "docs-card-body", al.detail));
      aGrid.appendChild(card);
    });
    auditPanel.appendChild(aGrid);
    if (Array.isArray(auth.enterpriseAssurance) && auth.enterpriseAssurance.length > 0) {
      auditPanel.appendChild(el("h3", "docs-mini-title", "Enterprise Security & Cryptographic Guarantees"));
      const eaGrid = el("div", "docs-two-col");
      auth.enterpriseAssurance.forEach(function (ea) {
        const card = el("div", "docs-info-card");
        card.appendChild(el("strong", "docs-decision-q", ea.title));
        card.appendChild(el("p", "docs-card-body", ea.detail));
        eaGrid.appendChild(card);
      });
      auditPanel.appendChild(eaGrid);
    }
    container.appendChild(auditPanel);

    // Runtime Env Var Table
    const envPanel = el("section", "docs-panel");
    envPanel.id = "auth-env";
    envPanel.appendChild(el("h2", "docs-section-title", "Identity, Audit & Security Guardrail Environment Variables"));
    const eWrap = el("div", "table-scroll");
    const eTbl = el("table", "docs-table");
    const eHead = document.createElement("thead");
    const eHr = document.createElement("tr");
    ["Environment Variable", "Default", "Behavior"].forEach(function (h) {
      eHr.appendChild(el("th", "", h));
    });
    eHead.appendChild(eHr);
    eTbl.appendChild(eHead);
    const eBody = document.createElement("tbody");
    auth.envVars.forEach(function (ev) {
      const tr = document.createElement("tr");
      const tdN = document.createElement("td");
      tdN.appendChild(el("code", "docs-code-inline", ev.name));
      tr.appendChild(tdN);
      const tdD = document.createElement("td");
      tdD.appendChild(el("code", "docs-code-inline", ev.default));
      tr.appendChild(tdD);
      tr.appendChild(el("td", "", ev.purpose));
      eBody.appendChild(tr);
    });
    eTbl.appendChild(eBody);
    eWrap.appendChild(eTbl);
    envPanel.appendChild(eWrap);
    container.appendChild(envPanel);
  }

  // ---- View 4: Detailed Component Specs & Capabilities ----
  function renderComponentsView() {
    const container = document.getElementById("view-components");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const comps = state.data.docsPortal.components;

    const topPanel = el("section", "docs-panel");
    topPanel.id = "comp-bridges";
    topPanel.appendChild(el("p", "docs-eyebrow", "COMPONENT REFERENCE · 15 BRIDGES · 4 BACKENDS · 40 SDK PACKAGES"));
    topPanel.appendChild(el("h1", "docs-page-title", "Component Specifications & Capability Breakdown"));
    topPanel.appendChild(
      el(
        "p",
        "docs-section-lead",
        "Detailed architectural specifications for all 15 canonical Tier-1 and Tier-2 bridges—including wire protocols, ports, manifest-synchronized API coverage, pluggable GCP backends, scaling guardrails, and Terraform entry points."
      )
    );

    // Filter toolbar
    const filterBar = el("div", "docs-filter-bar");
    const searchIn = document.createElement("input");
    searchIn.type = "search";
    searchIn.className = "docs-search-input";
    searchIn.placeholder = "Filter bridges (e.g. dynamodb, cosmos, amqp, kms, vertex)...";
    searchIn.value = docsState.compSearch;
    searchIn.addEventListener("input", function () {
      docsState.compSearch = searchIn.value.trim().toLowerCase();
      renderComponentsCardsOnly(cardsHost, comps.bridges);
    });
    filterBar.appendChild(searchIn);

    const mkSelect = function (opts, current, onChange) {
      const sel = document.createElement("select");
      sel.className = "docs-select";
      opts.forEach(function (o) {
        const opt = document.createElement("option");
        opt.value = o.val;
        opt.textContent = o.label;
        if (o.val === current) opt.selected = true;
        sel.appendChild(opt);
      });
      sel.addEventListener("change", function () {
        onChange(sel.value);
      });
      return sel;
    };

    filterBar.appendChild(
      mkSelect(
        [
          { val: "all", label: "All Clouds" },
          { val: "aws", label: "AWS" },
          { val: "azure", label: "Azure" },
          { val: "multi-cloud", label: "Multi-Cloud" },
        ],
        docsState.compFilterCloud,
        function (v) {
          docsState.compFilterCloud = v;
          renderComponentsCardsOnly(cardsHost, comps.bridges);
        }
      )
    );
    filterBar.appendChild(
      mkSelect(
        [
          { val: "all", label: "All Tiers" },
          { val: "tier-1", label: "Tier-1 (12 Core)" },
          { val: "tier-2", label: "Tier-2 (3 Extensions)" },
        ],
        docsState.compFilterTier,
        function (v) {
          docsState.compFilterTier = v;
          renderComponentsCardsOnly(cardsHost, comps.bridges);
        }
      )
    );
    filterBar.appendChild(
      mkSelect(
        [
          { val: "all", label: "All Stage-2 Tiers" },
          { val: "tier-a-wasm", label: "Tier-A (Wasm Kernel)" },
          { val: "tier-a-native", label: "Tier-A (Native 6-Way)" },
          { val: "tier-b-direct", label: "Tier-B (Stage 1 -> 3)" },
        ],
        docsState.compFilterStage2,
        function (v) {
          docsState.compFilterStage2 = v;
          renderComponentsCardsOnly(cardsHost, comps.bridges);
        }
      )
    );
    topPanel.appendChild(filterBar);

    const cardsHost = el("div", "docs-spec-list");
    renderComponentsCardsOnly(cardsHost, comps.bridges);
    topPanel.appendChild(cardsHost);
    container.appendChild(topPanel);

    // 4-Way NoSQL Backends
    const bePanel = el("section", "docs-panel");
    bePanel.id = "comp-backends";
    bePanel.appendChild(el("h2", "docs-section-title", "4-Way NoSQL Storage Backends (DynamoDB & Cosmos DB)"));
    bePanel.appendChild(
      makeCallout(
        "important",
        "Multi-Backend Build Flag (-tags nosql_multi_backend)",
        "Default Go bridge binaries include Firestore Enterprise and In-Memory drivers. To enable Cloud Spanner or Cloud Bigtable, compile bridges/Dockerfile.bridge with --build-arg GO_TAGS=nosql_multi_backend."
      )
    );
    const beWrap = el("div", "table-scroll");
    const beTbl = el("table", "docs-table");
    const beH = document.createElement("thead");
    const beHr = document.createElement("tr");
    ["backend_profile", "Backend", "Build Requirement", "Key Env Vars", "When to Choose"].forEach(function (h) {
      beHr.appendChild(el("th", "", h));
    });
    beH.appendChild(beHr);
    beTbl.appendChild(beH);
    const beB = document.createElement("tbody");
    comps.nosqlBackends.forEach(function (b) {
      const tr = document.createElement("tr");
      const tdP = document.createElement("td");
      tdP.appendChild(el("code", "docs-code-inline", b.profile));
      tr.appendChild(tdP);
      tr.appendChild(el("td", "docs-td-strong", b.name));
      tr.appendChild(el("td", "", b.buildTag));
      const tdE = document.createElement("td");
      tdE.appendChild(el("code", "docs-code-inline", b.envVars));
      tr.appendChild(tdE);
      tr.appendChild(el("td", "", b.whenToChoose));
      beB.appendChild(tr);
    });
    beTbl.appendChild(beB);
    beWrap.appendChild(beTbl);
    bePanel.appendChild(beWrap);
    container.appendChild(bePanel);

    // 5-Language Stage 2 SDK Ecosystem
    const sdkPanel = el("section", "docs-panel");
    sdkPanel.id = "comp-sdks";
    sdkPanel.appendChild(el("h2", "docs-section-title", "5-Language Stage 2 SDK Ecosystem (40 Packages)"));
    sdkPanel.appendChild(el("p", "docs-section-lead", comps.stage2Ecosystem.summary));
    const sdkGrid = el("div", "docs-two-col");
    const c1 = el("div", "docs-info-card");
    c1.appendChild(el("strong", "", "Tier-A Wasm-Kernel Backed (4 Bridges x 5 Languages = 20 Packages)"));
    c1.appendChild(el("p", "docs-card-body", comps.stage2Ecosystem.wasmBacked.join(", ")));
    c1.appendChild(el("p", "docs-muted-sm", "Executes one canonical Go 1.24 Sans-I/O engine (bridges/pkg/querycore/) directly in Go and via embedded sdks/wasm/bridge-kernel.wasm in Python, TypeScript, Java, and .NET."));
    const c2 = el("div", "docs-info-card");
    c2.appendChild(el("strong", "", "Tier-A Native 6-Way Sync (3 Bridges x 5 Languages = 15) + 5 Shared Core Packages"));
    c2.appendChild(el("p", "docs-card-body", comps.stage2Ecosystem.nativeSync.join(", ") + " + sdks/*/core"));
    c2.appendChild(el("p", "docs-muted-sm", "Languages: " + comps.stage2Ecosystem.languages.join(" · ") + ". Every package exposes .native / .NativeClient escape hatches and with_audit_actor(...)."));
    sdkGrid.appendChild(c1);
    sdkGrid.appendChild(c2);
    sdkPanel.appendChild(sdkGrid);
    container.appendChild(sdkPanel);

    // bridge-compass CLI Reference
    const cliPanel = el("section", "docs-panel");
    cliPanel.id = "comp-compass";
    cliPanel.appendChild(el("h2", "docs-section-title", "bridge-compass CLI Capabilities"));
    const cliWrap = el("div", "table-scroll");
    const cliTbl = el("table", "docs-table");
    const cliH = document.createElement("thead");
    const cliHr = document.createElement("tr");
    ["Stage", "Command", "Purpose"].forEach(function (h) {
      cliHr.appendChild(el("th", "", h));
    });
    cliH.appendChild(cliHr);
    cliTbl.appendChild(cliH);
    const cliB = document.createElement("tbody");
    comps.compassCommands.forEach(function (cm) {
      const tr = document.createElement("tr");
      tr.appendChild(el("td", "", cm.stage));
      const tdC = document.createElement("td");
      tdC.appendChild(el("code", "docs-code-inline", cm.cmd));
      tr.appendChild(tdC);
      tr.appendChild(el("td", "", cm.description));
      cliB.appendChild(tr);
    });
    cliTbl.appendChild(cliB);
    cliWrap.appendChild(cliTbl);
    cliPanel.appendChild(cliWrap);
    container.appendChild(cliPanel);
  }

  function renderComponentsCardsOnly(host, bridges) {
    clearEl(host);
    const filtered = bridges.filter(function (b) {
      if (docsState.compFilterCloud !== "all" && b.sourceCloud !== docsState.compFilterCloud) return false;
      if (docsState.compFilterTier !== "all" && b.tier !== docsState.compFilterTier) return false;
      if (docsState.compFilterStage2 !== "all" && b.stage2Tier !== docsState.compFilterStage2) return false;
      if (docsState.compSearch) {
        const hay = [
          b.slug,
          b.shortTitle,
          b.category,
          b.primaryGcpTarget,
          b.summary,
          (b.wireProtocols || []).map(function (wp) { return typeof wp === "string" ? wp : (wp && (wp.name || wp.transport)) || ""; }).join(" "),
        ]
          .join(" ")
          .toLowerCase();
        if (hay.indexOf(docsState.compSearch) === -1) return false;
      }
      return true;
    });

    if (filtered.length === 0) {
      host.appendChild(el("p", "muted-note", "No bridges match the active filters."));
      return;
    }

    filtered.forEach(function (b) {
      const card = el("article", "docs-spec-card");
      card.id = "spec-" + b.slug;

      const head = el("div", "docs-spec-head");
      const titleGroup = el("div");
      const badges = el("div", "docs-badge-row");
      badges.appendChild(el("span", "badge badge-" + b.tier, b.tier));
      badges.appendChild(el("span", "docs-pill docs-pill-neutral", b.sourceCloud.toUpperCase()));
      badges.appendChild(el("span", "docs-pill docs-pill-blue", b.category));
      badges.appendChild(el("span", "docs-pill docs-pill-green", b.stage2Label));
      titleGroup.appendChild(badges);

      const h3 = el("h3", "docs-spec-title", b.shortTitle + " ");
      h3.appendChild(el("code", "docs-code-inline", b.slug));
      titleGroup.appendChild(h3);
      titleGroup.appendChild(el("p", "docs-spec-target", "GCP Target: " + b.primaryGcpTarget));
      head.appendChild(titleGroup);

      const metaBox = el("div", "docs-spec-meta");
      metaBox.appendChild(
        el("span", "docs-meta-chip", "Port(s): " + (b.ports || []).map(function (p) { return ":" + p; }).join(", "))
      );
      const sc = b.statusCounts || {};
      metaBox.appendChild(
        el(
          "span",
          "docs-meta-chip",
          "APIs: " + (sc.supported || 0) + " supported / " + (b.operationCount || 0) + " total"
        )
      );
      head.appendChild(metaBox);
      card.appendChild(head);

      card.appendChild(el("p", "docs-card-body", b.summary));

      // Two-column Capabilities + Operational Notes
      const cols = el("div", "docs-two-col");
      const capCol = el("div");
      capCol.appendChild(el("h4", "docs-mini-title", "Key Capabilities"));
      const capUl = el("ul", "docs-check-list");
      (b.capabilities || []).forEach(function (c) {
        capUl.appendChild(el("li", "", c));
      });
      capCol.appendChild(capUl);
      cols.appendChild(capCol);

      const noteCol = el("div");
      noteCol.appendChild(el("h4", "docs-mini-title", "Protocols, Overrides & Scaling Guardrails"));
      const kv = el("div", "docs-kv-list");
      if (b.wireProtocols && b.wireProtocols.length > 0) {
        kv.appendChild(el("p", "docs-muted-sm", "Protocols: " + b.wireProtocols.map(function (wp) { return typeof wp === "string" ? wp : (wp && (wp.name || wp.transport)) || ""; }).filter(Boolean).join(", ")));
      }
      if (b.envOverrides && b.envOverrides.length > 0) {
        const pEnv = el("p", "docs-muted-sm", "Env Overrides: ");
        b.envOverrides.slice(0, 4).forEach(function (e, i) {
          if (i > 0) pEnv.appendChild(document.createTextNode(", "));
          pEnv.appendChild(el("code", "docs-code-inline", typeof e === "string" ? e : (e && e.variable) || ""));
        });
        kv.appendChild(pEnv);
      }
      noteCol.appendChild(kv);
      const sUl = el("ul", "docs-warn-list");
      (b.scalingNotes || []).forEach(function (sn) {
        sUl.appendChild(el("li", "", sn));
      });
      noteCol.appendChild(sUl);
      cols.appendChild(noteCol);
      card.appendChild(cols);

      // Actions
      const actions = el("div", "docs-spec-actions");
      if (b.apiComponentIds && b.apiComponentIds.length > 0) {
        const apiBtn = el("button", "btn-secondary btn-sm", "Inspect APIs & Support Matrix ->");
        apiBtn.type = "button";
        apiBtn.addEventListener("click", function () {
          openCompatibilityFromDocs(b.apiComponentIds[0], false);
        });
        actions.appendChild(apiBtn);
      }
      if (b.defaultPresetId && b.apiComponentIds && b.apiComponentIds.length > 0) {
        const wasmBtn = el("button", "btn-primary btn-sm", "Try Live Wasm Translator");
        wasmBtn.type = "button";
        wasmBtn.addEventListener("click", function () {
          openCompatibilityFromDocs(b.apiComponentIds[0], true);
        });
        actions.appendChild(wasmBtn);
      }
      const tfBtn = el("button", "btn-secondary btn-sm", "Terraform Module & Entry Points");
      tfBtn.type = "button";
      tfBtn.addEventListener("click", function () {
        openTerraformModuleFromDocs(b.slug);
      });
      actions.appendChild(tfBtn);
      actions.appendChild(makeExternalLink(b.specGithubUrl, "Full Markdown Spec on GitHub ->", "docs-ext-link"));
      card.appendChild(actions);

      host.appendChild(card);
    });
  }

  // ---- View 5: Terraform Modules & Optional Entry Points ----
  function renderTerraformView() {
    const container = document.getElementById("view-terraform");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const tf = state.data.docsPortal.terraform;

    // Minimal 10-line solo starter card before full enterprise topologies
    if (tf.minimalStarterHcl) {
      const stPanel = el("section", "docs-panel");
      stPanel.id = "tf-starter";
      stPanel.appendChild(el("p", "docs-eyebrow", "INFRASTRUCTURE AS CODE · " + tf.moduleCount + " COMPOSABLE MODULES"));
      stPanel.appendChild(el("h1", "docs-page-title", "Terraform Modules, Topologies & Optional Entry Points"));
      stPanel.appendChild(
        el(
          "p",
          "docs-section-lead",
          "Start in 10 lines for a personal project or prototype (sensible defaults handle IAM, Firestore, and non-root sidecar specs), then expand into full enterprise topologies, VPC gateways, CMEK, and 1-line Stage 3 retirement below."
        )
      );
      stPanel.appendChild(makeCodeCard(tf.minimalStarterHcl, "Minimal 10-Line Starter (Solo / Personal GCP Project)"));
      container.appendChild(stPanel);
    }

    // Topologies Section
    const topPanel = el("section", "docs-panel");
    topPanel.id = "tf-topologies";
    topPanel.appendChild(el("h2", "docs-section-title", "3 Deployment Topologies (Solo Sidecar to Enterprise VPC & Stage 3 Retirement)"));
    topPanel.appendChild(
      el(
        "p",
        "docs-section-lead",
        "Every bridge ships with a standalone Git-subpath Terraform module backed by terraform/modules/_shared. Reference modules directly without cloning the repo, customize optional entry points, and retire sidecars with a 1-line resources_only switch."
      )
    );

    const topoTabs = el("div", "docs-pill-tabs");
    tf.topologies.forEach(function (t) {
      const b = el(
        "button",
        t.id === docsState.tfTopologyTab ? "docs-pill-tab active" : "docs-pill-tab",
        t.name
      );
      b.type = "button";
      b.addEventListener("click", function () {
        docsState.tfTopologyTab = t.id;
        renderTerraformView();
      });
      topoTabs.appendChild(b);
    });
    topPanel.appendChild(topoTabs);

    const activeTopo =
      tf.topologies.find(function (t) {
        return t.id === docsState.tfTopologyTab;
      }) || tf.topologies[0];

    const topoBox = el("div", "docs-topo-detail");
    const tHead = el("div", "docs-panel-head");
    tHead.appendChild(el("h2", "docs-sub-title", activeTopo.name));
    tHead.appendChild(el("span", "docs-pill docs-pill-green", activeTopo.badge));
    topoBox.appendChild(tHead);
    topoBox.appendChild(el("p", "docs-card-body", activeTopo.summary));
    topoBox.appendChild(el("p", "docs-muted-sm", "When to choose: " + activeTopo.whenToChoose));
    topoBox.appendChild(
      el("p", "docs-muted-sm", "Allowed auth_mode values: " + activeTopo.allowedAuthModes.join(", "))
    );
    if (activeTopo.hclTabs && activeTopo.hclTabs.length > 1) {
      topoBox.appendChild(makeTabbedCodeCard(activeTopo.hclTabs));
    } else if (activeTopo.hclTabs && activeTopo.hclTabs.length === 1) {
      topoBox.appendChild(makeCodeCard(activeTopo.hclTabs[0].code, activeTopo.hclTabs[0].label));
    }
    topPanel.appendChild(topoBox);
    topPanel.appendChild(makeCallout("note", "Ingress, Cloud Armor & CMEK Boundaries", tf.externalInfraNote));
    container.appendChild(topPanel);

    // Interactive Per-Module Explorer (15 Bridge Modules)
    const modPanel = el("section", "docs-panel");
    modPanel.id = "tf-modules";
    modPanel.appendChild(el("h2", "docs-section-title", "Per-Bridge Terraform Module Explorer (All 15 Modules)"));
    modPanel.appendChild(
      el(
        "p",
        "docs-section-lead",
        "Select any bridge module below to inspect its exact Git source URI, allowed backend_profile values, provisioned GCP resources, and module-specific optional entry points parsed directly from variables.tf."
      )
    );

    const explorer = el("div", "docs-tf-explorer");
    const modList = el("div", "docs-tf-mod-list");
    tf.modules.forEach(function (m) {
      const btn = el(
        "button",
        m.slug === docsState.tfModuleSlug ? "docs-tf-mod-btn active" : "docs-tf-mod-btn",
        ""
      );
      btn.type = "button";
      btn.appendChild(el("strong", "", m.slug));
      btn.appendChild(el("span", "docs-muted-xs", m.shortTitle + " · +" + m.specificInputCount + " opts"));
      btn.addEventListener("click", function () {
        docsState.tfModuleSlug = m.slug;
        renderTerraformView();
      });
      modList.appendChild(btn);
    });
    explorer.appendChild(modList);

    const activeMod =
      tf.modules.find(function (m) {
        return m.slug === docsState.tfModuleSlug;
      }) || tf.modules[0];

    const detail = el("div", "docs-tf-mod-detail");
    const mHead = el("div", "docs-panel-head");
    const mTitle = el("h3", "docs-sub-title", activeMod.shortTitle + " ");
    mTitle.appendChild(el("code", "docs-code-inline", activeMod.sourcePath));
    mHead.appendChild(mTitle);
    mHead.appendChild(makeExternalLink(activeMod.githubUrl, "View variables.tf ->", "docs-ext-link"));
    detail.appendChild(mHead);

    const metaRow = el("div", "docs-badge-row");
    metaRow.appendChild(el("span", "badge badge-" + activeMod.tier, activeMod.tier));
    metaRow.appendChild(
      el("span", "docs-pill docs-pill-blue", "Default backend_profile: " + (activeMod.defaultBackendProfile || "default"))
    );
    if (activeMod.allowedBackendProfiles && activeMod.allowedBackendProfiles.length > 1) {
      metaRow.appendChild(
        el("span", "docs-pill docs-pill-neutral", "Pluggable: " + activeMod.allowedBackendProfiles.join(" | "))
      );
    }
    detail.appendChild(metaRow);

    if (activeMod.provisionedResources && activeMod.provisionedResources.length > 0) {
      detail.appendChild(el("h4", "docs-mini-title", "GCP Resources Provisioned"));
      const rUl = el("ul", "docs-check-list");
      activeMod.provisionedResources.forEach(function (r) {
        rUl.appendChild(el("li", "", r));
      });
      detail.appendChild(rUl);
    }

    if (activeMod.exampleHcl) {
      detail.appendChild(makeCodeCard(activeMod.exampleHcl, "Terraform HCL — " + activeMod.slug));
    }

    detail.appendChild(
      el(
        "h4",
        "docs-mini-title",
        "Module-Specific Optional Entry Points (" + activeMod.specificInputCount + " variables beyond Canonical 18)"
      )
    );
    detail.appendChild(makeVarsTable(activeMod.specificInputs || []));

    if (activeMod.extraOutputs && activeMod.extraOutputs.length > 0) {
      detail.appendChild(el("h4", "docs-mini-title", "Additional Module Outputs (beyond Canonical 6)"));
      detail.appendChild(makeOutputsTable(activeMod.extraOutputs));
    }

    explorer.appendChild(detail);
    modPanel.appendChild(explorer);
    container.appendChild(modPanel);

    // Shared Base Module (_shared) Canonical 18 + Canonical 6
    const shPanel = el("section", "docs-panel");
    shPanel.id = "tf-shared";
    const shHead = el("div", "docs-panel-head");
    shHead.appendChild(el("h2", "docs-section-title", "Uniform Contract Across All 15 Modules (terraform/modules/_shared)"));
    shHead.appendChild(makeExternalLink(tf.sharedGithubUrl, "Inspect _shared/variables.tf ->", "docs-ext-link"));
    shPanel.appendChild(shHead);
    shPanel.appendChild(
      el("p", "docs-section-lead", "Every bridge module accepts the exact same Canonical 18 inputs (2 required + 16 optional) and emits the exact same Canonical 6 outputs.")
    );
    shPanel.appendChild(el("h3", "docs-mini-title", "Canonical 18 Inputs"));
    shPanel.appendChild(makeVarsTable(tf.canonical18Inputs || []));
    shPanel.appendChild(el("h3", "docs-mini-title", "Canonical 6 Outputs"));
    shPanel.appendChild(makeOutputsTable(tf.canonical6Outputs || []));
    container.appendChild(shPanel);

    // Optional Shared Entry Points (Grouped)
    const optPanel = el("section", "docs-panel");
    optPanel.id = "tf-optional";
    optPanel.appendChild(el("h2", "docs-section-title", "Optional Infrastructure Entry Points (_shared)"));
    optPanel.appendChild(
      el(
        "p",
        "docs-section-lead",
        "Beyond the Canonical 18 inputs, terraform/modules/_shared exposes fine-grained optional entry points for networking, Cloud Run sizing, GKE native sidecars, identity federation, and audit sinks."
      )
    );

    const grpTabs = el("div", "docs-pill-tabs");
    tf.sharedOptionalGroups.forEach(function (g) {
      const b = el(
        "button",
        g.id === docsState.tfSharedGroup ? "docs-pill-tab active" : "docs-pill-tab",
        g.title
      );
      b.type = "button";
      b.addEventListener("click", function () {
        docsState.tfSharedGroup = g.id;
        renderTerraformView();
      });
      grpTabs.appendChild(b);
    });
    optPanel.appendChild(grpTabs);

    const activeGrp =
      tf.sharedOptionalGroups.find(function (g) {
        return g.id === docsState.tfSharedGroup;
      }) || tf.sharedOptionalGroups[0];
    optPanel.appendChild(el("p", "docs-card-body", activeGrp.description));
    optPanel.appendChild(makeVarsTable(activeGrp.variables || []));
    container.appendChild(optPanel);
  }

  function makeVarsTable(varsList) {
    const wrap = el("div", "table-scroll");
    const tbl = el("table", "docs-table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    ["Variable", "Type", "Default", "Description"].forEach(function (h) {
      hr.appendChild(el("th", "", h));
    });
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    varsList.forEach(function (v) {
      const tr = document.createElement("tr");
      const tdN = document.createElement("td");
      tdN.appendChild(el("code", "docs-code-inline", v.name));
      if (v.required) {
        tdN.appendChild(document.createTextNode(" "));
        tdN.appendChild(el("span", "docs-pill docs-pill-amber", "required"));
      }
      tr.appendChild(tdN);
      const tdT = document.createElement("td");
      tdT.appendChild(el("code", "docs-code-inline", v.type || "any"));
      tr.appendChild(tdT);
      const tdD = document.createElement("td");
      tdD.appendChild(el("code", "docs-code-inline", v.required ? "(required)" : String(v.default)));
      tr.appendChild(tdD);
      tr.appendChild(el("td", "", v.description || ""));
      tbody.appendChild(tr);
    });
    tbl.appendChild(tbody);
    wrap.appendChild(tbl);
    return wrap;
  }

  function makeOutputsTable(outList) {
    const wrap = el("div", "table-scroll");
    const tbl = el("table", "docs-table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    ["Output", "Description"].forEach(function (h) {
      hr.appendChild(el("th", "", h));
    });
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    outList.forEach(function (o) {
      const tr = document.createElement("tr");
      const tdN = document.createElement("td");
      tdN.appendChild(el("code", "docs-code-inline", o.name));
      tr.appendChild(tdN);
      tr.appendChild(el("td", "", o.description || ""));
      tbody.appendChild(tr);
    });
    tbl.appendChild(tbody);
    wrap.appendChild(tbl);
    return wrap;
  }

  // ---- View 6: Operations, Troubleshooting & Playbooks ----
  function renderOperationsView() {
    const container = document.getElementById("view-operations");
    if (!container || !state.data || !state.data.docsPortal) return;
    clearEl(container);

    const ops = state.data.docsPortal.operations;

    // Migration & Operations Lifecycle
    const lifePanel = el("section", "docs-panel");
    lifePanel.id = "ops-lifecycle";
    lifePanel.appendChild(el("p", "docs-eyebrow", "DAY-2 OPERATIONS · TROUBLESHOOTING · PLAYBOOKS"));
    lifePanel.appendChild(el("h1", "docs-page-title", "Operations, Diagnostics & Production Cutover"));
    lifePanel.appendChild(
      el("p", "docs-section-lead", "Use bridge-compass across every stage of your migration—from initial static scanning to live sidecar diagnostics, staging traffic replay, and zero-downtime Stage 3 cutover.")
    );
    const ol = el("ol", "docs-steps-list");
    ops.lifecycleSteps.forEach(function (st, i) {
      const li = el("li", "docs-step-card");
      const head = el("div", "docs-step-head");
      head.appendChild(el("span", "docs-step-num", "Phase " + String(i + 1)));
      head.appendChild(el("h3", "docs-step-title", st.step));
      li.appendChild(head);
      li.appendChild(el("p", "docs-step-desc", st.detail));
      li.appendChild(makeCodeCard(st.command, "bridge-compass CLI"));
      ol.appendChild(li);
    });
    lifePanel.appendChild(ol);
    container.appendChild(lifePanel);

    // Coding Agent Adoption Kit (Claude Code, Codex, Antigravity agy, Cursor)
    if (ops.agentAdoption) {
      const ag = ops.agentAdoption;
      const agPanel = el("section", "docs-panel");
      agPanel.id = "ops-agents";
      agPanel.appendChild(el("p", "docs-eyebrow", "AI-ASSISTED ADOPTION · LLMS.TXT · AGENT PLAYBOOK"));
      agPanel.appendChild(el("h2", "docs-section-title", ag.title));
      agPanel.appendChild(el("p", "docs-section-lead", ag.summary));
      const fGrid = el("div", "docs-card-grid");
      (ag.files || []).forEach(function (f) {
        const card = el("div", "docs-info-card");
        card.appendChild(makeExternalLink(f.url, f.label + " ->", "docs-ext-link"));
        card.appendChild(el("p", "docs-card-body", f.desc));
        fGrid.appendChild(card);
      });
      agPanel.appendChild(fGrid);
      if (ag.prompt) {
        agPanel.appendChild(el("h3", "docs-mini-title", "Ready-to-Paste Prompt for Claude Code, Codex, or Antigravity (agy)"));
        agPanel.appendChild(makeCodeCard(ag.prompt, "Coding Agent Adoption Prompt"));
      }
      container.appendChild(agPanel);
    }

    // Error Origin Diagnostics Table
    const errPanel = el("section", "docs-panel");
    errPanel.id = "ops-errors";
    errPanel.appendChild(el("h2", "docs-section-title", "Troubleshooting by X-Bridge-Error-Origin Header"));
    errPanel.appendChild(
      el("p", "docs-section-lead", "Every non-2xx bridge response stamps X-Bridge-Error-Origin so operators immediately know whether an error came from a control-plane guard, strict semantic mode, auth verification, request validation, or upstream GCP.")
    );
    const eWrap = el("div", "table-scroll");
    const eTbl = el("table", "docs-table");
    const eH = document.createElement("thead");
    const eHr = document.createElement("tr");
    ["X-Bridge-Error-Origin", "HTTP Status", "Meaning", "How to Resolve"].forEach(function (h) {
      eHr.appendChild(el("th", "", h));
    });
    eH.appendChild(eHr);
    eTbl.appendChild(eH);
    const eB = document.createElement("tbody");
    ops.errorOrigins.forEach(function (eo) {
      const tr = document.createElement("tr");
      const tdH = document.createElement("td");
      tdH.appendChild(el("code", "docs-code-inline", eo.header));
      tr.appendChild(tdH);
      tr.appendChild(el("td", "docs-td-strong", eo.httpStatus));
      tr.appendChild(el("td", "", eo.meaning));
      tr.appendChild(el("td", "", eo.remediation));
      eB.appendChild(tr);
    });
    eTbl.appendChild(eB);
    eWrap.appendChild(eTbl);
    errPanel.appendChild(eWrap);
    container.appendChild(errPanel);

    // Scaling & Cloud Physics Mitigations
    const scPanel = el("section", "docs-panel");
    scPanel.id = "ops-scaling";
    scPanel.appendChild(el("h2", "docs-section-title", "Cloud Physics, Quotas & Scaling Mitigations"));
    const scGrid = el("div", "docs-card-grid");
    ops.scalingMitigations.forEach(function (sm) {
      const card = el("div", "docs-info-card");
      card.appendChild(el("h3", "docs-card-title", sm.bottleneck));
      card.appendChild(el("p", "docs-muted-sm", "Risk: " + sm.impact));
      card.appendChild(el("p", "docs-card-body", "Built-in Mitigation: " + sm.mitigation));
      scGrid.appendChild(card);
    });
    scPanel.appendChild(scGrid);
    container.appendChild(scPanel);

    // Playbooks & Architecture Specs Directory
    const dirPanel = el("section", "docs-panel");
    dirPanel.id = "ops-docs";
    dirPanel.appendChild(el("h2", "docs-section-title", "Full Playbooks, Architecture Guides & Quickstarts"));
    const dGrid = el("div", "docs-card-grid");
    ops.docsDirectory.forEach(function (grp) {
      const card = el("div", "docs-info-card");
      card.appendChild(el("h3", "docs-card-title", grp.group));
      const ul = el("ul", "docs-link-list");
      grp.items.forEach(function (it) {
        const li = document.createElement("li");
        li.appendChild(makeExternalLink(it.url, it.title + " ->", "docs-ext-link"));
        li.appendChild(el("p", "docs-muted-xs", it.desc));
        ul.appendChild(li);
      });
      card.appendChild(ul);
      dGrid.appendChild(card);
    });
    dirPanel.appendChild(dGrid);
    container.appendChild(dirPanel);
  }

  function applyHashRoute() {
    const raw = String(window.location.hash || "").replace(/^#/, "").trim();
    if (!raw) {
      navigateToView("overview", { updateHash: false, scrollTop: false });
      return;
    }
    if (raw.indexOf("bridge=") === 0) {
      navigateToView("compatibility", { updateHash: false, scrollTop: false });
      return;
    }
    const parts = raw.split("/");
    const viewId = parts[0];
    const subId = parts.length > 1 ? parts.slice(1).join("/") : "";

    if (viewId === "terraform" && subId) {
      docsState.tfModuleSlug = subId;
      renderTerraformView();
      navigateToView("terraform", { subId: subId, anchorId: "tf-modules", updateHash: false });
      return;
    }
    if (viewId === "compatibility" && subId) {
      openCompatibilityFromDocs(subId, false);
      return;
    }
    if (viewId === "components" && subId) {
      navigateToView("components", { subId: subId, anchorId: "spec-" + subId, updateHash: false });
      return;
    }
    navigateToView(viewId, { updateHash: false, scrollTop: false });
  }

  function initDocsPortalShell() {
    if (!state.data || !state.data.docsPortal) return;
    renderOverviewView();
    renderQuickstartView();
    renderAuthView();
    renderComponentsView();
    renderTerraformView();
    renderOperationsView();

    if (!docsState.initialized) {
      docsState.initialized = true;
      document.querySelectorAll("[data-nav-view]").forEach(function (btn) {
        btn.addEventListener("click", function () {
          const target = btn.getAttribute("data-nav-view") || "overview";
          navigateToView(target);
        });
      });
      window.addEventListener("hashchange", applyHashRoute);
    }
    applyHashRoute();
  }
"""


def render_docs_portal_js() -> str:
    """Return the browser-side multi-section docs portal renderer source."""
    return DOCS_PORTAL_JS
