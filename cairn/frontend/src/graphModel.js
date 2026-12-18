import { DEFAULT_LOCALE, createTranslator } from "./i18n/core.js";

const defaultTranslate = createTranslator(DEFAULT_LOCALE);

export const GRAPH_VIEW_MODES = Object.freeze(["signal", "active", "all", "classic"]);
export const DEFAULT_GRAPH_VIEW_MODE = "signal";

const SEVERITY_RANK = Object.freeze({
  critical: 4,
  high: 3,
  medium: 2,
  low: 1,
  info: 0,
});

export function normalizeGraphViewMode(mode) {
  return GRAPH_VIEW_MODES.includes(mode) ? mode : DEFAULT_GRAPH_VIEW_MODE;
}

function wrapLabel(text, width, fontSize) {
  const lines = [];
  let line = "";
  let used = 0;
  for (const char of Array.from(text)) {
    const size = /[\u1100-\u115f\u2e80-\ua4cf\uac00-\ud7a3\uf900-\ufaff\ufe10-\uffef]/.test(char)
      ? fontSize : /\s/.test(char) ? fontSize * 0.35 : fontSize * 0.62;
    if (line && used + size > width) {
      lines.push(line);
      line = "";
      used = 0;
    }
    line += char;
    used += size;
  }
  if (line) lines.push(line);
  return lines.length ? lines : [" "];
}

export function indexFindingsByFact(findings = []) {
  const byFact = new Map();
  for (const finding of findings || []) {
    if (!finding) continue;
    const status = String(finding.review_status || finding.status || "").toLowerCase();
    if (status === "ignored") continue;
    const rawSeverity = String(finding.severity || "").toLowerCase();
    const hasRank = Object.hasOwn(SEVERITY_RANK, rawSeverity);
    const rank = hasRank ? SEVERITY_RANK[rawSeverity] : -1;
    const factIds = new Set();
    if (finding.fact_id) factIds.add(finding.fact_id);
    if (Array.isArray(finding.source_fact_ids)) {
      for (const id of finding.source_fact_ids) {
        if (id) factIds.add(id);
      }
    }
    for (const factId of factIds) {
      const prev = byFact.get(factId) || { count: 0, maxSeverity: null, maxRank: -1, titles: [] };
      const next = {
        count: prev.count + 1,
        maxSeverity: rank > prev.maxRank ? rawSeverity : prev.maxSeverity,
        maxRank: Math.max(prev.maxRank, rank),
        titles: finding.title ? [...prev.titles, String(finding.title)] : prev.titles,
      };
      byFact.set(factId, next);
    }
  }
  return byFact;
}

function classifyStep(step) {
  const retryCapped = !step.to && !step.abandoned && !step.worker && (step.failure_count || 0) >= 3;
  const isFailed = step.outcome === "failed" || retryCapped;
  const isOpen = !step.to;
  const isActiveOrQueued = isOpen && !step.abandoned && !isFailed;
  const nodeType = isFailed
    ? "step_failed"
    : step.abandoned
      ? "step_abandoned"
      : step.worker
        ? "in_progress"
        : "unclaimed";
  const edgeStatus = step.to
    ? "concluded"
    : isFailed
      ? "failed"
      : step.abandoned
        ? "abandoned"
        : step.worker
          ? "in_progress"
          : "unclaimed";
  return { isFailed, isOpen, isActiveOrQueued, nodeType, edgeStatus };
}

function factNode(item, nodeType, t, options = {}) {
  const { findingInfo = null, collapsed = false, hiddenCount = 0 } = options;
  const title = item.id === "origin"
    ? t("graph.origin")
    : String(item.title || item.description || item.id).replace(/\s+/g, " ").trim();
  const chars = Array.from(title);
  const summary = chars.length > 24 ? `${chars.slice(0, 24).join("")}...` : title;
  const fontSize = nodeType === "fact" ? 10 : 11;
  const textWidth = nodeType === "origin" ? 60 : 116;
  const lines = wrapLabel(summary, textWidth, fontSize);
  if (collapsed && hiddenCount > 0) {
    lines.push(`[+${hiddenCount}]`);
  }
  const classes = [];
  if (collapsed && hiddenCount > 0) classes.push("node-collapsed");
  const node = {
    data: {
      id: item.id,
      label: lines.join("\n"),
      description: item.description,
      nodeType,
      status: item.status,
      kind: item.kind,
      testResult: item.test_result,
      width: nodeType === "origin" ? (collapsed && hiddenCount > 0 ? 74 : 64) : 136,
      height: Math.max(38, Math.ceil(lines.length * fontSize * 1.4 + 20)),
      sourceIds: item.from || item.source_fact_ids || (item.parent_goal_id ? [item.parent_goal_id] : []),
      findingCount: findingInfo?.count || 0,
      findingSeverity: findingInfo?.maxSeverity || null,
      collapsed: Boolean(collapsed && hiddenCount > 0),
      hiddenCount: collapsed ? hiddenCount : 0,
    },
  };
  if (classes.length) node.classes = classes.join(" ");
  return node;
}

function wouldCreateCycle(childId, parentId, primaryParentOf) {
  if (childId === parentId) return true;
  let cursor = parentId;
  const seen = new Set([childId]);
  while (cursor) {
    if (seen.has(cursor)) return true;
    seen.add(cursor);
    cursor = primaryParentOf.get(cursor);
  }
  return false;
}

function buildPrimarySpine(facts, steps) {
  const factIdSet = new Set(facts.map((fact) => fact.id));
  const factOrder = new Map();
  facts.forEach((fact, index) => {
    factOrder.set(fact.id, fact.id === "origin" ? -1 : index);
  });

  const stepEntries = steps.map((step) => {
    const target = step.to || step.id;
    const seen = new Set();
    const sources = [];
    for (const src of step.from || []) {
      if (src && src !== target && factIdSet.has(src) && !seen.has(src)) {
        seen.add(src);
        sources.push(src);
      }
    }
    return { step, target, sources, meta: classifyStep(step) };
  });

  // Longest-path depth from origin so each step attaches to its most specific parent.
  const depth = new Map();
  if (factIdSet.has("origin")) depth.set("origin", 0);
  const maxDepth = Math.max(1, facts.length + steps.length);
  for (let round = 0; round < maxDepth; round += 1) {
    let changed = false;
    for (const entry of stepEntries) {
      for (const src of entry.sources) {
        if (!depth.has(src)) continue;
        const candidate = depth.get(src) + 1;
        if (candidate <= maxDepth && (!depth.has(entry.target) || candidate > depth.get(entry.target))) {
          depth.set(entry.target, candidate);
          changed = true;
        }
      }
    }
    if (!changed) break;
  }

  const primaryParentOf = new Map();
  const secondaryParentsByTarget = new Map();
  const secondaryParentsByStep = new Map();

  for (const entry of stepEntries) {
    const rankedSources = [...entry.sources].sort((a, b) => {
      const depthDiff = (depth.has(b) ? depth.get(b) : -1) - (depth.has(a) ? depth.get(a) : -1);
      if (depthDiff !== 0) return depthDiff;
      return (factOrder.get(b) ?? -1) - (factOrder.get(a) ?? -1);
    });

    let primarySource = null;
    for (const candidate of rankedSources) {
      if (!wouldCreateCycle(entry.target, candidate, primaryParentOf)) {
        primarySource = candidate;
        break;
      }
    }
    if (!primarySource && rankedSources.length > 0) {
      primarySource = rankedSources[0];
    }

    entry.primarySource = primarySource;
    entry.secondarySources = primarySource
      ? rankedSources.filter((src) => src !== primarySource)
      : [];

    if (primarySource && !primaryParentOf.has(entry.target) && !wouldCreateCycle(entry.target, primarySource, primaryParentOf)) {
      primaryParentOf.set(entry.target, primarySource);
    }

    if (entry.secondarySources.length > 0) {
      const targetRefs = secondaryParentsByTarget.get(entry.target) || [];
      const stepRefs = secondaryParentsByStep.get(entry.step.id) || [];
      for (const src of entry.secondarySources) {
        const ref = {
          source: src,
          target: entry.target,
          stepId: entry.step.id,
          label: entry.step.description,
          status: entry.meta.edgeStatus,
        };
        targetRefs.push(ref);
        stepRefs.push(ref);
      }
      secondaryParentsByTarget.set(entry.target, targetRefs);
      secondaryParentsByStep.set(entry.step.id, stepRefs);
    }
  }

  const stepEntryById = new Map(stepEntries.map((entry) => [entry.step.id, entry]));
  const orphanFactLinks = new Map();
  for (const fact of facts) {
    if (!fact?.id || fact.id === "origin" || primaryParentOf.has(fact.id)) continue;
    const producerStepId = fact.producer_step_id;
    if (!producerStepId) continue;
    const producerEntry = stepEntryById.get(producerStepId);
    if (!producerEntry || producerEntry.target === fact.id) continue;
    const candidates = [];
    const targetParent = primaryParentOf.get(producerEntry.target);
    if (targetParent && targetParent !== fact.id) candidates.push(targetParent);
    for (const src of producerEntry.sources) {
      if (src && src !== fact.id) candidates.push(src);
    }
    if (factIdSet.has("origin")) candidates.push("origin");
    const parent = candidates.find((candidate) => !wouldCreateCycle(fact.id, candidate, primaryParentOf));
    if (!parent) continue;
    primaryParentOf.set(fact.id, parent);
    orphanFactLinks.set(fact.id, {
      source: parent,
      stepId: producerEntry.step.id,
      label: producerEntry.step.description,
      status: producerEntry.meta.edgeStatus,
    });
  }

  return {
    factIdSet,
    stepEntries,
    primaryParentOf,
    secondaryParentsByTarget,
    secondaryParentsByStep,
    orphanFactLinks,
  };
}

function closePrimaryAncestors(seeds, primaryParentOf, includeOrigin) {
  const closed = new Set(seeds);
  if (includeOrigin) closed.add("origin");
  const queue = [...closed];
  while (queue.length > 0) {
    const current = queue.pop();
    const parent = primaryParentOf.get(current);
    if (parent && !closed.has(parent)) {
      closed.add(parent);
      queue.push(parent);
    }
  }
  return closed;
}

function isSignalFact(fact, findingInfo) {
  if (fact.id === "origin") return true;
  const kind = String(fact.kind || "").toLowerCase();
  const testResult = String(fact.test_result || "").toLowerCase();
  if (testResult === "supported") return true;
  if ((findingInfo?.maxRank ?? -1) >= SEVERITY_RANK.medium) return true;
  if (kind === "negative_result" || kind === "execution_error") return false;
  if (testResult === "not_observed" || testResult === "inconclusive" || testResult === "execution_error") return false;
  return true;
}

function computeCollapseState(keptNodeIds, goalIdSet, factIdSet, primaryParentOf, requestedCollapsedIds) {
  const childrenInView = new Map();
  for (const nodeId of keptNodeIds) {
    if (goalIdSet.has(nodeId)) continue;
    const parent = primaryParentOf.get(nodeId);
    if (parent && keptNodeIds.has(parent) && !goalIdSet.has(parent)) {
      const list = childrenInView.get(parent) || [];
      list.push(nodeId);
      childrenInView.set(parent, list);
    }
  }

  const descendantsCache = new Map();
  const getDescendants = (nodeId, visiting = new Set()) => {
    if (descendantsCache.has(nodeId)) return descendantsCache.get(nodeId);
    if (visiting.has(nodeId)) return new Set();
    visiting.add(nodeId);
    const result = new Set();
    for (const child of childrenInView.get(nodeId) || []) {
      result.add(child);
      for (const grand of getDescendants(child, visiting)) {
        result.add(grand);
      }
    }
    visiting.delete(nodeId);
    descendantsCache.set(nodeId, result);
    return result;
  };

  const collapsibleIds = new Set();
  for (const nodeId of keptNodeIds) {
    if (!factIdSet.has(nodeId)) continue;
    if (getDescendants(nodeId).size > 0) {
      collapsibleIds.add(nodeId);
    }
  }

  const requestedSet = requestedCollapsedIds instanceof Set
    ? requestedCollapsedIds
    : new Set(Array.isArray(requestedCollapsedIds) ? requestedCollapsedIds : []);

  const hiddenByCollapse = new Set();
  const collapsedCounts = new Map();

  // First collect all candidate hidden sets, then keep only top-most collapsed roots
  // (so nested collapsed nodes don't double-count hidden nodes).
  const activeCandidates = [...requestedSet].filter((id) => collapsibleIds.has(id));
  const candidateDescendantSets = new Map(activeCandidates.map((id) => [id, getDescendants(id)]));
  const effectiveCollapsed = activeCandidates.filter(
    (id) => !activeCandidates.some((other) => other !== id && candidateDescendantSets.get(other).has(id)),
  );

  for (const id of effectiveCollapsed) {
    const desc = candidateDescendantSets.get(id);
    collapsedCounts.set(id, desc.size);
    for (const hiddenId of desc) {
      hiddenByCollapse.add(hiddenId);
    }
  }

  return {
    collapsibleIds,
    collapsedCounts,
    hiddenByCollapse,
    collapsedSummary: {
      collapsedCount: effectiveCollapsed.length,
      hiddenNodeCount: hiddenByCollapse.size,
    },
  };
}

export function findCollapsedAncestors(nodeId, primaryParentOf, collapsedIds) {
  if (!nodeId || !primaryParentOf) return [];
  const collapsedSet = collapsedIds instanceof Set
    ? collapsedIds
    : new Set(Array.isArray(collapsedIds) ? collapsedIds : []);
  if (collapsedSet.size === 0) return [];
  const ancestors = [];
  const seen = new Set([nodeId]);
  let cursor = primaryParentOf.get(nodeId);
  while (cursor && !seen.has(cursor)) {
    seen.add(cursor);
    if (collapsedSet.has(cursor)) ancestors.push(cursor);
    cursor = primaryParentOf.get(cursor);
  }
  return ancestors;
}

export function searchGraphElements(detail, query, visibleNodeIds = null, visibleStepIds = null) {
  const term = String(query || "").trim().toLowerCase();
  if (!term || !detail) return { visibleMatches: [], totalMatches: 0 };

  const facts = detail.facts || [];
  const steps = detail.steps || [];
  const goals = detail.goals || [];
  const findingMap = indexFindingsByFact(detail.findings || []);

  const allMatches = [];
  const seenKey = new Set();
  const pushMatch = (match) => {
    const key = `${match.type}:${match.id}`;
    if (seenKey.has(key)) return;
    seenKey.add(key);
    allMatches.push(match);
  };

  for (const fact of facts) {
    const findingInfo = findingMap.get(fact.id);
    const haystack = [
      fact.id,
      fact.title,
      fact.description,
      fact.kind,
      fact.test_result,
      findingInfo?.maxSeverity,
      ...(findingInfo?.titles || []),
    ]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    if (haystack.includes(term)) {
      pushMatch({ type: "fact", id: fact.id, targetNodeId: fact.id });
    }
  }

  for (const goal of goals) {
    const haystack = [goal.id, goal.title, goal.description, goal.status]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    if (haystack.includes(term)) {
      pushMatch({ type: "goal", id: goal.id, targetNodeId: goal.id });
    }
  }

  for (const step of steps) {
    const haystack = [step.id, step.description, step.worker, step.outcome, step.failure_reason]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    if (haystack.includes(term)) {
      pushMatch({
        type: "step",
        id: step.id,
        targetNodeId: step.to || step.id,
        isOpen: !step.to,
      });
    }
  }

  const visibleMatches = allMatches.filter((match) => {
    if (match.type === "step") {
      if (match.isOpen) return !visibleNodeIds || visibleNodeIds.has(match.id);
      return !visibleStepIds || visibleStepIds.has(match.id);
    }
    return !visibleNodeIds || visibleNodeIds.has(match.id);
  });

  return {
    visibleMatches,
    totalMatches: allMatches.length,
  };
}

// This is a read-only view projection; protocol objects are never rewritten.
export function computeGraphView(detail, t = defaultTranslate, options = {}) {
  const mode = GRAPH_VIEW_MODES.includes(options.mode) ? options.mode : "classic";
  const facts = detail?.facts || [];
  const goals = detail?.goals || [];
  const steps = detail?.steps || [];
  const findings = detail?.findings || [];

  const findingMap = indexFindingsByFact(findings);
  const goalIdSet = new Set(goals.map((goal) => goal.id));
  const {
    factIdSet,
    stepEntries,
    primaryParentOf,
    secondaryParentsByTarget,
    secondaryParentsByStep,
    orphanFactLinks,
  } = buildPrimarySpine(facts, steps);

  const hasOrigin = factIdSet.has("origin");
  const allNodeIds = new Set([
    ...facts.map((fact) => fact.id),
    ...goals.map((goal) => goal.id),
    ...stepEntries.filter((entry) => entry.meta.isOpen).map((entry) => entry.step.id),
  ]);

  const projectCompleted = String(detail?.project?.status || "").toLowerCase() === "completed";
  const activeStepEntries = projectCompleted
    ? []
    : stepEntries.filter((entry) => entry.meta.isActiveOrQueued);
  const activeStepCount = activeStepEntries.length;
  const activeSeeds = new Set();
  for (const entry of activeStepEntries) {
    activeSeeds.add(entry.step.id);
  }
  for (const goal of goals) {
    activeSeeds.add(goal.id);
    for (const factId of goal.from || []) {
      if (factIdSet.has(factId)) activeSeeds.add(factId);
    }
  }
  const activeNodeIds = closePrimaryAncestors(activeSeeds, primaryParentOf, hasOrigin);

  const signalSeeds = new Set(activeSeeds);
  for (const fact of facts) {
    if (isSignalFact(fact, findingMap.get(fact.id))) {
      signalSeeds.add(fact.id);
    }
  }
  const signalNodeIds = closePrimaryAncestors(signalSeeds, primaryParentOf, hasOrigin);

  const counts = {
    signal: signalNodeIds.size,
    active: projectCompleted ? 0 : activeNodeIds.size,
    all: allNodeIds.size,
    classic: allNodeIds.size,
  };

  if (mode === "classic") {
    const nodes = facts.map((fact) =>
      factNode(fact, fact.id === "origin" ? "origin" : "fact", t, {
        findingInfo: findingMap.get(fact.id),
      }),
    );
    const edges = [];
    for (const goal of goals) {
      nodes.push(factNode(goal, "goal", t));
      if (goal.parent_goal_id) {
        edges.push({
          data: {
            id: `goal:${goal.parent_goal_id}:${goal.id}`,
            source: goal.parent_goal_id,
            target: goal.id,
            status: "goal_child",
            label: t("graph.goalChild"),
          },
        });
      } else {
        edges.push({
          data: {
            id: `goal-origin:${goal.id}`,
            source: "origin",
            target: goal.id,
            status: "goal_evidence",
            label: t("graph.goal"),
          },
        });
      }
      for (const factId of new Set(goal.from || [])) {
        edges.push({
          data: {
            id: `goal-evidence:${factId}:${goal.id}`,
            source: factId,
            target: goal.id,
            status: "goal_evidence",
            label: t("graph.completionEvidence"),
          },
        });
      }
    }
    const visibleStepIds = new Set();
    for (const entry of stepEntries) {
      const { step, meta } = entry;
      if (meta.isOpen) {
        nodes.push({
          classes: step.worker && !step.abandoned && !meta.isFailed ? "node-active-worker" : "",
          data: {
            id: step.id,
            stepId: step.id,
            label: step.priority > 0 ? `↑${step.priority}` : "?",
            description: step.description,
            sourceIds: step.from || [],
            worker: step.worker || null,
            failureCount: step.failure_count || 0,
            failureReason: step.failure_reason || null,
            nodeType: meta.nodeType,
            width: 24,
            height: 24,
          },
        });
      }
      for (const source of step.from || []) {
        edges.push({
          data: {
            id: `step:${step.id}:${source}`,
            source,
            target: step.to || step.id,
            stepId: step.id,
            label: step.description,
            status: meta.edgeStatus,
          },
        });
      }
      if (step.goal_id) {
        edges.push({
          data: {
            id: `scope:${step.id}:${step.goal_id}`,
            source: step.to || step.id,
            target: step.goal_id,
            stepId: step.id,
            status: "step_scope",
            label: t("graph.advanceGoal"),
          },
        });
      }
    }
    for (const [factId, link] of orphanFactLinks) {
      edges.push({
        data: {
          id: `step:${link.stepId}:${factId}:${link.source}`,
          source: link.source,
          target: factId,
          stepId: link.stepId,
          label: link.label,
          status: link.status,
        },
      });
    }
    const ids = new Set(nodes.map((node) => node.data.id));
    const validEdges = edges.filter((edge) => ids.has(edge.data.source) && ids.has(edge.data.target));
    for (const edge of validEdges) {
      if (edge.data.stepId) visibleStepIds.add(edge.data.stepId);
    }
    for (const entry of stepEntries) {
      if (entry.meta.isOpen && ids.has(entry.step.id)) visibleStepIds.add(entry.step.id);
    }
    return {
      mode,
      elements: [...nodes, ...validEdges],
      counts,
      activeStepCount,
      keptNodeIds: ids,
      hiddenByCollapse: new Set(),
      visibleNodeIds: ids,
      visibleStepIds,
      collapsibleIds: new Set(),
      collapsedSummary: { collapsedCount: 0, hiddenNodeCount: 0 },
      secondaryParentsByTarget,
      secondaryParentsByStep,
      primaryParentOf,
    };
  }

  const keptNodeIds = mode === "signal"
    ? signalNodeIds
    : mode === "active"
      ? activeNodeIds
      : allNodeIds;

  const {
    collapsibleIds,
    collapsedCounts,
    hiddenByCollapse,
    collapsedSummary,
  } = computeCollapseState(keptNodeIds, goalIdSet, factIdSet, primaryParentOf, options.collapsedIds);

  const visibleNodeIds = new Set([...keptNodeIds].filter((id) => !hiddenByCollapse.has(id)));
  const nodes = [];
  const edges = [];

  for (const fact of facts) {
    if (!visibleNodeIds.has(fact.id)) continue;
    const hiddenCount = collapsedCounts.get(fact.id) || 0;
    nodes.push(
      factNode(fact, fact.id === "origin" ? "origin" : "fact", t, {
        findingInfo: findingMap.get(fact.id),
        collapsed: hiddenCount > 0,
        hiddenCount,
      }),
    );
  }

  for (const goal of goals) {
    if (!visibleNodeIds.has(goal.id)) continue;
    nodes.push(factNode(goal, "goal", t));
    const visibleEvidence = [...new Set(goal.from || [])].filter((factId) => visibleNodeIds.has(factId));
    if (goal.parent_goal_id && visibleNodeIds.has(goal.parent_goal_id)) {
      edges.push({
        classes: "clean-edge",
        data: {
          id: `goal:${goal.parent_goal_id}:${goal.id}`,
          source: goal.parent_goal_id,
          target: goal.id,
          status: "goal_child",
          label: t("graph.goalChild"),
        },
      });
    } else if (visibleEvidence.length === 0 && visibleNodeIds.has("origin")) {
      edges.push({
        classes: "clean-edge",
        data: {
          id: `goal-origin:${goal.id}`,
          source: "origin",
          target: goal.id,
          status: "goal_evidence",
          label: t("graph.goal"),
        },
      });
    }
    for (const factId of visibleEvidence) {
      edges.push({
        classes: "clean-edge",
        data: {
          id: `goal-evidence:${factId}:${goal.id}`,
          source: factId,
          target: goal.id,
          status: "goal_evidence",
          label: t("graph.completionEvidence"),
        },
      });
    }
  }

  const visibleStepIds = new Set();
  for (const entry of stepEntries) {
    const { step, target, meta, primarySource, sources, secondarySources } = entry;
    if (!visibleNodeIds.has(target)) continue;
    if (meta.isOpen) {
      nodes.push({
        classes: step.worker && !step.abandoned && !meta.isFailed ? "node-active-worker" : "",
        data: {
          id: step.id,
          stepId: step.id,
          label: step.priority > 0 ? `↑${step.priority}` : "?",
          description: step.description,
          sourceIds: step.from || [],
          worker: step.worker || null,
          failureCount: step.failure_count || 0,
          failureReason: step.failure_reason || null,
          nodeType: meta.nodeType,
          width: 24,
          height: 24,
        },
      });
      visibleStepIds.add(step.id);
    }
    const chosenSource = primarySource && visibleNodeIds.has(primarySource)
      ? primarySource
      : sources.find((src) => visibleNodeIds.has(src)) || null;
    if (chosenSource) {
      edges.push({
        classes: "clean-edge",
        data: {
          id: `step:${step.id}:${chosenSource}`,
          source: chosenSource,
          target,
          stepId: step.id,
          label: step.description,
          status: meta.edgeStatus,
          secondaryCount: secondarySources.length,
        },
      });
      visibleStepIds.add(step.id);
    }
  }
  for (const [factId, link] of orphanFactLinks) {
    if (!visibleNodeIds.has(factId) || !visibleNodeIds.has(link.source)) continue;
    edges.push({
      classes: "clean-edge",
      data: {
        id: `step:${link.stepId}:${factId}:${link.source}`,
        source: link.source,
        target: factId,
        stepId: link.stepId,
        label: link.label,
        status: link.status,
        secondaryCount: 0,
      },
    });
    visibleStepIds.add(link.stepId);
  }

  const ids = new Set(nodes.map((node) => node.data.id));
  const validEdges = edges.filter((edge) => ids.has(edge.data.source) && ids.has(edge.data.target));

  return {
    mode,
    elements: [...nodes, ...validEdges],
    counts,
    activeStepCount,
    keptNodeIds,
    hiddenByCollapse,
    visibleNodeIds: ids,
    visibleStepIds,
    collapsibleIds,
    collapsedSummary,
    secondaryParentsByTarget,
    secondaryParentsByStep,
    primaryParentOf,
  };
}

export function buildFactGraph(detail, t = defaultTranslate, options) {
  return computeGraphView(detail, t, options || { mode: "classic" }).elements;
}

export function fitFactGraph(cy) {
  if (!cy || !cy.elements().length || !cy.width() || !cy.height()) return;
  cy.fit(cy.elements(), 40);
  if (cy.zoom() > 1) {
    cy.zoom(1);
    cy.center(cy.elements());
  }
}
