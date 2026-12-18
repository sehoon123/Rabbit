import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  availableWorkerPresets,
  batchWorkerTestSuccessMessage,
  workerDraftForPiBackend,
  workerTestSuccessMessage,
} from "./workerPresets.js";
import {
  workerLoadErrorDescriptor,
  workerModelLabel,
  workerModelSearchText,
  workerTestFailureDescriptor,
} from "./workerPresentation.js";
import { startBoundedTraceRefresh, startSerialRefresh } from "./traceRefresh.js";
import cytoscape from "cytoscape";
import dagre from "cytoscape-dagre";
import elk from "cytoscape-elk";
import klay from "cytoscape-klay";
import {
  Activity,
  AlertCircle,
  AlertTriangle,
  ArrowLeft,
  Bot,
  Brain,
  CalendarDays,
  Check,
  CheckCheck,
  CheckCircle2,
  ChevronLeft,
  ChevronDown,
  Copy,
  CornerDownRight,
  ChevronRight,
  Circle,
  Clock,
  Download,
  Eye,
  EyeOff,
  FileText,
  Folder,
  Globe,
  History,
  Home,
  KeyRound,
  Loader2,
  Lock,
  LayoutGrid,
  List,
  LogOut,
  Monitor,
  Maximize2,
  MoreVertical,
  Moon,
  Network,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Save,
  Search,
  Settings,
  Shield,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Square,
  Sun,
  Tag,
  Terminal,
  Trash2,
  User,
  X,
  Zap,
} from "lucide-react";
import { apiRequest, downloadFromApi } from "./api";
import { errorMessageDescriptor, getBrowserStorage, resolveLocalizedMessage } from "./i18n/core.js";
import { SUPPORTED_LOCALES, useI18n } from "./i18n/index.jsx";
import {
  createAuthGenerationController,
  createAuthProbeController,
  executeAuthFencedDelete,
} from "./authGeneration";
import {
  PROJECT_REOPEN_DESCRIPTION_SEED,
  buildProjectCreateBody,
  buildProjectHintRequest,
  buildProjectReopenRequest,
  createProjectStatusController,
  createTextActionDraftController,
  projectStatusSessionExpiredToast,
  projectStatusUpdatedToast,
  createProjectStatusRefreshRegistry,
  isDefinitiveProjectStatusError,
  prepareProjectSubmission,
  projectIdFromCreation,
  projectStatusErrorToast,
} from "./projectSubmission";
import {
  DEFAULT_GRAPH_VIEW_MODE,
  computeGraphView,
  findCollapsedAncestors,
  fitFactGraph,
  normalizeGraphViewMode,
  searchGraphElements,
} from "./graphModel";
import { findingText, findingType } from "./resultsPresentation.js";
import {
  buildWorkerSessionRows,
  formatSessionBytes,
  formatSessionClock,
  formatSessionDuration,
  formatToolArguments,
  isSessionActive,
  progressDelta,
  sessionEndpointUrl,
  sessionPhaseView,
  sessionRawJsonlUrl,
} from "./workerSessionUi.js";
import {
  INITIAL_PROJECT_DETAIL_REQUEST_STATE,
  beginProjectDetailRequest,
  completeProjectDetailRequest,
  createSerialReadGate,
  failProjectDetailRequest,
  isTerminalProjectReadStatus,
  projectBecameInactive,
  projectListActionBlockReason,
  projectSummaryCounts,
  projectSummaryProgressMeta,
  projectSummaryProgressState,
} from "./projectLifecycle.js";
import {
  SETTINGS_FALLBACK,
  buildPasswordUpdateRequest,
  buildSettingsCleanupRequest,
  buildSettingsUpdateRequest,
} from "./settingsOperations.js";
import {
  TEMPLATE_CATEGORIES,
  buildTemplateCreateRequest,
  templateCategory,
  templateDeleteConfirmation,
} from "./templatePresentation.js";
import { clientReportDownloadFilename, reportModelReadyDescriptor, vulnerabilityReportErrorDescriptor } from "./vulnerabilityReportPresentation.js";
import NotificationBell from "./components/notifications/NotificationBell";
import {
  Badge,
  ConfirmModal,
  EmptyState,
  MetricCard,
  MiniStat,
  Modal,
  PageHeader,
  ProjectSummaryCard,
  Toast,
  VulnerabilitySummaryCard,
} from "./components/ui";
import {
  SEVERITY_META,
  TASK_TYPES,
  auditRowModel,
  authErrorDescriptor,
  clampText,
  cn,
  confidenceLabel,
  decideReasonLabel,
  factKindMeta,
  go,
  goalStatusLabel,
  goalStatusMeta,
  healthLabel as localizedHealthLabel,
  isValidPasswordLength,
  offsetDateKey,
  outcomeLabel,
  parseHash,
  pageLoadErrorDescriptor,
  preventComposedEnterSubmit,
  projectCampaignEvidenceModel,
  projectCardEvidenceModel,
  projectStatusMeta,
  reviewStatusLabel,
  severityLabel as localizedSeverityLabel,
  severityMeta,
  shouldOpenVulnerabilityFromKey,
  sourceLabel,
  stepStatusLabel,
  testResultMeta,
  testResultLabel,
  traceKindLabel,
  traceLoadErrorDescriptor,
  tracePhaseLabel,
  traceStatusLabel,
  traceToolStatusLabel,
  workerStatusLabel,
  workerStatusMeta,
} from "./utils";

try {
  cytoscape.use(dagre);
  cytoscape.use(elk);
  cytoscape.use(klay);
} catch {
  // Vite HMR may register the extension more than once.
}

const APP_NAME = "Rabbit";
const HUMAN_WORKER = "Human";
const STATUS_READ_TIMEOUT_MS = 15000;
const SECRET_MASK = "********";
const VULN_FOCUS_STORAGE_KEY = "rabbit:vuln-focus";
const PROJECT_PRESET_STORAGE_KEY = "rabbit:project-preset";
const WORKER_PRESET_STORAGE_KEY = "rabbit:worker-preset";
const VULN_FILTERS_STORAGE_KEY = "rabbit:vuln-filters";
const GRAPH_VIEW_MODE_STORAGE_KEY = "rabbit:graph-view-mode";

function queueVulnerabilityFocus(id, hash = "#/vulnerabilities") {
  if (typeof window !== "undefined" && id) {
    window.sessionStorage.setItem(VULN_FOCUS_STORAGE_KEY, String(id));
  }
  go(hash);
}

function queueRoutePreset(storageKey, payload, hash) {
  if (typeof window !== "undefined") {
    window.sessionStorage.setItem(storageKey, JSON.stringify(payload || {}));
  }
  go(hash);
}

function consumeRoutePreset(storageKey) {
  if (typeof window === "undefined") return null;
  const raw = window.sessionStorage.getItem(storageKey);
  if (!raw) return null;
  window.sessionStorage.removeItem(storageKey);
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

function useRoute() {
  const [route, setRoute] = useState(parseHash);

  useEffect(() => {
    const onHash = () => setRoute(parseHash());
    window.addEventListener("hashchange", onHash);
    if (!window.location.hash) {
      window.location.hash = "#/dashboard";
    }
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  return route;
}

const toastMessage = errorMessageDescriptor;

function requestProjectRead(path) {
  return apiRequest(path, { timeoutMs: STATUS_READ_TIMEOUT_MS });
}

function useAsyncAction(setToast, authController) {
  return useCallback(
    async (label, action) => {
      const snapshot = authController.capture();
      try {
        const result = await action();
        if (label && authController.isCurrent(snapshot)) {
          setToast({
            type: "success",
            ...(typeof label === "string" ? { message: label } : label),
          });
        }
        return result;
      } catch (error) {
        if (authController.isCurrent(snapshot)) {
          if (error?.status === 401) {
            setToast({ type: "danger", messageKey: "shell.sessionExpired" });
          } else {
            setToast({
              type: "danger",
              message: error.message,
              messageKey: error.messageKey || (!error.message ? "common.operationFailed" : undefined),
              messageParams: error.messageParams,
              uncertain: error.uncertain,
            });
          }
        }
        throw error;
      }
    },
    [authController, setToast],
  );
}

export default function App() {
  const { t } = useI18n();
  const route = useRoute();
  const [user, setUser] = useState(null);
  const [authChecked, setAuthChecked] = useState(false);
  const [authTransitioning, setAuthTransitioning] = useState(false);
  const [toast, setToast] = useState(null);
  const [passwordOpen, setPasswordOpen] = useState(false);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [confirmState, setConfirmState] = useState(null);
  const [theme, setTheme] = useState(() => {
    // Dark is the default (Terminal CLI aesthetic). Only flip to light when
    // the user has explicitly opted into it; absent storage → dark.
    if (typeof window === "undefined") return "dark";
    try {
      return getBrowserStorage(window)?.getItem("rabbit-theme") === "light" ? "light" : "dark";
    } catch {
      return "dark";
    }
  });
  const [, setStatusRegistryVersion] = useState(0);
  const statusControllerRef = useRef(null);
  const statusRefreshRegistryRef = useRef(null);
  const authControllerRef = useRef(null);
  const authProbeRef = useRef(null);
  const authApplicationPromiseRef = useRef(null);
  const logoutPromiseRef = useRef(null);
  if (!statusControllerRef.current) {
    statusControllerRef.current = createProjectStatusController(() => {
      setStatusRegistryVersion((version) => version + 1);
    });
  }
  if (!statusRefreshRegistryRef.current) {
    statusRefreshRegistryRef.current = createProjectStatusRefreshRegistry(() => {
      setStatusRegistryVersion((version) => version + 1);
    });
  }
  if (!authControllerRef.current) {
    authControllerRef.current = createAuthGenerationController(setConfirmState);
  }
  if (!authProbeRef.current) {
    authProbeRef.current = createAuthProbeController(
      authControllerRef.current,
      () => apiRequest("/api/auth/me"),
    );
  }
  const statusController = statusControllerRef.current;
  const statusRefreshRegistry = statusRefreshRegistryRef.current;
  const authController = authControllerRef.current;
  const authProbe = authProbeRef.current;
  const runAction = useAsyncAction(setToast, authController);

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    try {
      getBrowserStorage(window)?.setItem("rabbit-theme", theme);
    } catch {
      // Theme persistence is optional in storage-restricted browsers.
    }
  }, [theme]);

  const toggleTheme = useCallback(() => {
    setTheme((prev) => (prev === "dark" ? "light" : "dark"));
  }, []);

  const confirmAction = useCallback(
    (options) => authController.confirm(options),
    [authController],
  );

  const resolveConfirm = useCallback(
    (result) => authController.resolveConfirmation(result),
    [authController],
  );

  const startAuthProbe = useCallback((afterAuthMutation = false) => {
    if (authApplicationPromiseRef.current) return authApplicationPromiseRef.current;
    let request;
    request = (async () => {
      const outcome = await (
        afterAuthMutation ? authProbe.loadAfterAuthMutation() : authProbe.load()
      );
      if (outcome.accepted) {
        setUser(outcome.user);
        if (afterAuthMutation && outcome.user) setToast(null);
      }
      setAuthChecked(true);
      return Boolean(outcome.accepted && outcome.user);
    })().finally(() => {
      if (authApplicationPromiseRef.current === request) {
        authApplicationPromiseRef.current = null;
      }
    });
    authApplicationPromiseRef.current = request;
    return request;
  }, [authProbe]);

  const loadUser = useCallback(() => startAuthProbe(false), [startAuthProbe]);
  const admitAfterLogin = useCallback(() => {
    const olderProbe = authApplicationPromiseRef.current;
    if (!olderProbe) return startAuthProbe(true);
    return olderProbe.then(() => startAuthProbe(true));
  }, [startAuthProbe]);

  useEffect(() => {
    loadUser();
  }, [loadUser]);

  useEffect(() => {
    if (!toast) return undefined;
    const timer = window.setTimeout(() => setToast(null), 4200);
    return () => window.clearTimeout(timer);
  }, [toast]);

  const logout = useCallback(() => {
    if (logoutPromiseRef.current) return logoutPromiseRef.current;
    const ticket = authController.beginLogout();
    if (!ticket) return Promise.resolve(false);
    setAuthTransitioning(true);
    const request = (async () => {
      try {
        await apiRequest("/api/auth/logout", { method: "POST" });
        if (authController.completeLogout(ticket, true)) setUser(null);
        return true;
      } catch (error) {
        authController.completeLogout(ticket, false);
        setToast({
          type: "danger",
          ...toastMessage(error),
          ...(!error?.messageKey && !error?.message ? { messageKey: "shell.logoutFailed" } : {}),
        });
        return false;
      } finally {
        logoutPromiseRef.current = null;
        setAuthTransitioning(false);
      }
    })();
    logoutPromiseRef.current = request;
    return request;
  }, [authController]);

  const publishStatusRefresh = useCallback((snapshot, projectId, options) => {
    if (!authController.isCurrent(snapshot)) return;
    statusRefreshRegistry.publish(snapshot.actorId, projectId, options);
  }, [authController, statusRefreshRegistry]);

  const submitProjectStatus = useCallback(async (command) => {
    const snapshot = authController.capture();
    const actorId = snapshot.actorId;
    if (
      !command
      || command.actorId !== actorId
      || statusController.getPending(actorId, command.projectId) !== command
      || statusController.isInFlight(actorId, command.projectId)
    ) {
      return false;
    }
    try {
      const outcome = await statusController.submit(actorId, command, (request) =>
        apiRequest(request.path, request.options)
      );
      if (outcome.started && authController.isCurrent(snapshot)) {
        setToast(projectStatusUpdatedToast());
        publishStatusRefresh(snapshot, command.projectId, { confirmed: true });
      }
      return outcome.started;
    } catch (error) {
      if (!authController.isCurrent(snapshot)) return false;
      if (error?.status === 401) {
        if (authController.expire(snapshot)) {
          setToast(null);
          setUser(null);
          setToast(projectStatusSessionExpiredToast());
        }
        return false;
      }
      setToast(projectStatusErrorToast(error));
      if (isDefinitiveProjectStatusError(error)) {
        publishStatusRefresh(snapshot, command.projectId);
      }
      return false;
    }
  }, [authController, publishStatusRefresh, statusController]);

  if (!authChecked || authTransitioning) {
    return (
      <div className="boot-screen">
        <Loader2 className="spin" size={28} />
        <span>{authTransitioning ? t("shell.loggingOut") : t("shell.loadingRabbit")}</span>
      </div>
    );
  }

  if (!user) {
    return (
      <>
        <AuthPage onAuthed={admitAfterLogin} setToast={setToast} />
        {toast && <Toast toast={toast} onClose={() => setToast(null)} />}
      </>
    );
  }

  return (
    <div className="app-shell">
      <TopNav
        route={route}
        user={user}
        theme={theme}
        onToggleTheme={toggleTheme}
        onLogout={logout}
        onPassword={() => setPasswordOpen(true)}
        onSettings={() => setSettingsOpen(true)}
        setToast={setToast}
      />
      <main className="app-main">
        {route.page === "project" ? (
          <ProjectWorkspace
            key={`${user.id}:${route.projectId}`}
            projectId={route.projectId}
            actorId={user.id}
            authController={authController}
            statusController={statusController}
            submitProjectStatus={submitProjectStatus}
            publishStatusRefresh={publishStatusRefresh}
            statusRefreshSequence={statusRefreshRegistry.getProjectSequence(user.id, route.projectId)}
            runAction={runAction}
            setToast={setToast}
            confirmAction={confirmAction}
          />
        ) : route.page === "vulnerabilities" ? (
          <VulnerabilitiesPage route={route} runAction={runAction} setToast={setToast} confirmAction={confirmAction} />
        ) : route.page === "workers" ? (
          <WorkersPage runAction={runAction} setToast={setToast} confirmAction={confirmAction} />
        ) : route.page === "templates" ? (
          <TemplatesPage runAction={runAction} setToast={setToast} confirmAction={confirmAction} />
        ) : route.page === "audit" ? (
          <AuditPage setToast={setToast} />
        ) : route.page === "projects" ? (
          <ProjectsPage
            actorId={user.id}
            authController={authController}
            statusController={statusController}
            submitProjectStatus={submitProjectStatus}
            statusRefreshRegistry={statusRefreshRegistry}
            publishStatusRefresh={publishStatusRefresh}
            runAction={runAction}
            setToast={setToast}
            confirmAction={confirmAction}
          />
        ) : (
          <DashboardPage runAction={runAction} setToast={setToast} />
        )}
      </main>
      {passwordOpen && <PasswordModal onClose={() => setPasswordOpen(false)} runAction={runAction} />}
      {settingsOpen && <SettingsModal onClose={() => setSettingsOpen(false)} runAction={runAction} />}
      {confirmState && (
        <ConfirmModal
          {...confirmState.options}
          title={resolveLocalizedMessage(confirmState.options.title, t)}
          message={resolveLocalizedMessage(confirmState.options.message, t)}
          confirmLabel={resolveLocalizedMessage(confirmState.options.confirmLabel, t)}
          cancelLabel={resolveLocalizedMessage(confirmState.options.cancelLabel, t)}
          onConfirm={() => resolveConfirm(true)}
          onCancel={() => resolveConfirm(false)}
        />
      )}
      {toast && <Toast toast={toast} onClose={() => setToast(null)} />}
    </div>
  );
}

function TopNav({ route, user, theme, onToggleTheme, onLogout, onPassword, onSettings, setToast }) {
  const { t } = useI18n();
  const mainNav = [
    ["projects", t("nav.projects"), Folder],
    ["vulnerabilities", t("nav.vulnerabilityReports"), AlertTriangle],
    ["workers", t("nav.workers"), Monitor],
    ["templates", t("nav.templates"), FileText],
  ];
  const activeNav = mainNav.find(([key]) => route.page === key || (key === "projects" && route.page === "project"));
  const sectionLabel =
    route.page === "dashboard"
      ? t("nav.dashboard")
      : route.page === "audit"
        ? t("nav.audit")
        : activeNav?.[1] || APP_NAME;
  const reportSubnav = [
    { title: null, items: [["overview", t("nav.reportOverview")]] },
    {
      title: t("nav.bySeverity"),
      items: [
        ["critical", t("nav.criticalVulnerabilities")],
        ["high", t("nav.highVulnerabilities")],
        ["medium", t("nav.mediumVulnerabilities")],
        ["low", t("nav.lowVulnerabilities")],
      ],
    },
    {
      title: t("nav.byReviewStatus"),
      items: [
        ["confirmed", t("nav.confirmedVulnerabilities")],
        ["ignored", t("nav.ignoredVulnerabilities")],
      ],
    },
    { title: null, items: [["export-records", t("nav.exportRecords")]] },
  ];
  const vulnRouteActive = route.page === "vulnerabilities";
  const [reportExpanded, setReportExpanded] = useState(vulnRouteActive);
  const [reportManual, setReportManual] = useState(false);
  const activeView = route.page === "vulnerabilities" ? route.view || "overview" : null;
  const searchPlaceholder =
    route.page === "projects" || route.page === "project"
      ? t("search.projectsPlaceholder")
      : t("search.vulnerabilitiesPlaceholder");

  useEffect(() => {
    if (vulnRouteActive) {
      if (!reportManual) setReportExpanded(true);
      return;
    }
    setReportExpanded(false);
    setReportManual(false);
  }, [reportManual, vulnRouteActive]);

  const toggleVulnerabilityNav = () => {
    if (!vulnRouteActive) {
      setReportManual(false);
      setReportExpanded(true);
      go("#/vulnerabilities");
      return;
    }
    setReportManual(true);
    setReportExpanded((prev) => !prev);
  };

  return (
    <>
      <header className="top-utility">
        <button className="brand" type="button" onClick={() => go("#/dashboard")}>
          <span className="brand-mark">
            <img src="/static/rabbit-icon.png" alt="Rabbit" />
          </span>
          <span>{APP_NAME}</span>
        </button>
        <div className="top-section-label">{sectionLabel}</div>
        <GlobalSearch setToast={setToast} placeholder={searchPlaceholder} shortcutLabel="⌘K" />
        <div className="nav-actions">
          <NotificationBell setToast={setToast} />
          <button
            className="icon-button"
            type="button"
            onClick={onToggleTheme}
            aria-label={theme === "dark" ? t("nav.switchToLight") : t("nav.switchToDark")}
            title={theme === "dark" ? t("nav.lightMode") : t("nav.darkMode")}
          >
            {theme === "dark" ? <Sun size={16} /> : <Moon size={16} />}
          </button>
          <button className="user-chip" type="button" onClick={onPassword} title={t("nav.changePassword")}>
            <span className="user-avatar">{(user.username || "U").slice(0, 1).toUpperCase()}</span>
            <span className="user-name">{user.username}</span>
          </button>
          <button className="icon-button" type="button" onClick={onLogout} aria-label={t("nav.logout")} title={t("nav.logout")}>
            <LogOut size={16} />
          </button>
        </div>
      </header>
      <aside className="top-nav">
        <nav className="nav-tabs" aria-label={t("nav.main")}>
          <button
            className={cn("nav-tab", route.page === "dashboard" && "active")}
            type="button"
            onClick={() => go("#/dashboard")}
          >
            <Home size={17} />
            {t("nav.home")}
          </button>
          {mainNav.map(([key, label, Icon]) => {
            const active = route.page === key || (key === "projects" && route.page === "project");
            return (
              <div key={key} className={cn("nav-group", active && "active", key === "vulnerabilities" && reportExpanded && "expanded")}>
                <button
                  className={cn("nav-tab", active && key !== "vulnerabilities" && "active", key === "vulnerabilities" && active && "module-open")}
                  type="button"
                  onClick={() => (key === "vulnerabilities" ? toggleVulnerabilityNav() : go(key === "projects" ? "#/projects" : `#/${key}`))}
                >
                  <Icon size={17} />
                  {label}
                  {key === "vulnerabilities" && <ChevronDown className="nav-caret" size={14} />}
                </button>
                {key === "vulnerabilities" && reportExpanded && (
                  <div className="sub-nav">
                    {reportSubnav.map((group, index) => (
                      <div key={group.title || `group-${index}`} className="sub-nav-group">
                        {group.title && <span className="sub-nav-group-label">{group.title}</span>}
                        <div className="sub-nav-list">
                          {group.items.map(([view, label]) => (
                            <button
                              key={view}
                              className={cn(activeView === view && "active")}
                              type="button"
                              onClick={() => go(view === "overview" ? "#/vulnerabilities" : `#/vulnerabilities/${view}`)}
                            >
                              <span className="sub-nav-indicator" />
                              {label}
                            </button>
                          ))}
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
          <button
            className={cn("nav-tab", route.page === "audit" && "active")}
            type="button"
            onClick={() => go("#/audit")}
          >
            <History size={17} />
            {t("nav.audit")}
          </button>
          <button className="nav-tab" type="button" onClick={onSettings}>
            <Settings size={17} />
            {t("nav.settings")}
          </button>
        </nav>
        <div className="sidebar-foot">
          <FileText size={15} />
          <span>{t("nav.defaultWorkspace")}</span>
        </div>
      </aside>
    </>
  );
}

function GlobalSearch({ setToast, placeholder, shortcutLabel = "" }) {
  const { t } = useI18n();
  const [term, setTerm] = useState("");
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [data, setData] = useState({ vulnerabilities: [], projects: [] });
  const wrapRef = useRef(null);
  const cacheRef = useRef(null);

  // Lazily fetch the full vulnerability + project lists once, then filter
  // client-side as the user types. Kept lightweight: one fetch per session,
  // refreshed only when the dropdown is opened after being closed a while.
  const ensureData = useCallback(async () => {
    if (cacheRef.current && Date.now() - cacheRef.current.at < 60000) return cacheRef.current.payload;
    const [vulns, projects] = await Promise.all([
      apiRequest("/api/vulnerabilities").catch(() => []),
      apiRequest("/projects").catch(() => []),
    ]);
    const payload = {
      vulnerabilities: Array.isArray(vulns) ? vulns : [],
      projects: Array.isArray(projects) ? projects : [],
    };
    cacheRef.current = { at: Date.now(), payload };
    return payload;
  }, []);

  useEffect(() => {
    const value = term.trim().toLowerCase();
    if (!value) {
      setData({ vulnerabilities: [], projects: [] });
      setOpen(false);
      return undefined;
    }
    let cancelled = false;
    setLoading(true);
    const timer = window.setTimeout(async () => {
      try {
        const payload = await ensureData();
        if (cancelled) return;
        const vulnerabilities = payload.vulnerabilities
          .filter((item) =>
            [item.title, item.fact_id, item.project_name, item.project_id, item.description]
              .filter(Boolean)
              .some((field) => String(field).toLowerCase().includes(value)),
          )
          .slice(0, 6);
        const projects = payload.projects
          .filter((item) =>
            [item.title, item.id, item.goal, item.origin]
              .filter(Boolean)
              .some((field) => String(field).toLowerCase().includes(value)),
          )
          .slice(0, 5);
        setData({ vulnerabilities, projects });
        setOpen(true);
      } catch (error) {
        if (!cancelled && setToast) {
          setToast({
            type: "danger",
            ...toastMessage(error),
            ...(!error?.messageKey && !error?.message ? { messageKey: "search.failed" } : {}),
          });
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    }, 220);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [term, ensureData, setToast]);

  useEffect(() => {
    const onClick = (event) => {
      if (wrapRef.current && !wrapRef.current.contains(event.target)) setOpen(false);
    };
    document.addEventListener("mousedown", onClick);
    return () => document.removeEventListener("mousedown", onClick);
  }, []);

  const reset = () => {
    setTerm("");
    setOpen(false);
  };

  const goVuln = (vuln) => {
    reset();
    go(`#/vulnerabilities?q=${encodeURIComponent(vuln.title || vuln.fact_id || "")}`);
  };

  const goProject = (project) => {
    reset();
    go(`#/projects/${project.id}`);
  };

  const hasResults = data.vulnerabilities.length > 0 || data.projects.length > 0;

  return (
    <div className="global-search-wrap" ref={wrapRef}>
      <label className="global-search">
        <Search size={15} />
        <input
          value={term}
          placeholder={placeholder || t("search.vulnerabilitiesPlaceholder")}
          aria-label={t("search.global")}
          onChange={(event) => setTerm(event.target.value)}
          onFocus={() => term.trim() && setOpen(true)}
          onKeyDown={(event) => {
            if (event.key === "Escape") reset();
          }}
        />
        {!term && shortcutLabel && <span className="global-search-shortcut">{shortcutLabel}</span>}
        {term && (
          <button type="button" className="global-search-clear" onClick={reset} aria-label={t("common.clearSearch")}>
            <X size={14} />
          </button>
        )}
      </label>
      {open && term.trim() && (
        <div className="search-dropdown">
          {loading && !hasResults ? (
            <div className="search-empty">
              <Loader2 className="spin" size={16} />
              <span>{t("search.searching")}</span>
            </div>
          ) : !hasResults ? (
            <div className="search-empty">
              <Search size={16} />
              <span>{t("search.noResults")}</span>
            </div>
          ) : (
            <>
              {data.vulnerabilities.length > 0 && (
                <section className="search-section">
                  <header>{t("search.vulnerabilities")}</header>
                  {data.vulnerabilities.map((vuln) => {
                    const meta = severityMeta(t, vuln.severity);
                    return (
                      <button key={`v-${vuln.id}`} type="button" className="search-item" onClick={() => goVuln(vuln)}>
                        <span className={cn("search-dot", vuln.severity)} />
                        <span className="search-item-main">
                          <strong>{clampText(vuln.title, 42)}</strong>
                          <small>
                            {meta.label} · {vuln.fact_id} · {vuln.project_name}
                          </small>
                        </span>
                      </button>
                    );
                  })}
                </section>
              )}
              {data.projects.length > 0 && (
                <section className="search-section">
                  <header>{t("search.projects")}</header>
                  {data.projects.map((project) => (
                    <button key={`p-${project.id}`} type="button" className="search-item" onClick={() => goProject(project)}>
                      <span className="search-icon">
                        <Folder size={15} />
                      </span>
                      <span className="search-item-main">
                        <strong>{clampText(project.title, 42)}</strong>
                        <small>{project.id}</small>
                      </span>
                    </button>
                  ))}
                </section>
              )}
            </>
          )}
        </div>
      )}
    </div>
  );
}

function AuditPage({ setToast }) {
  const { t, formatDateTime } = useI18n();
  const [entries, setEntries] = useState([]);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!silent) setLoading(true);
    try {
      const list = await apiRequest("/api/audit?limit=100");
      setEntries(Array.isArray(list) ? list : []);
    } catch (error) {
      if (!silent) setToast(pageLoadErrorDescriptor(error, "audit.loadFailed"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [setToast]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    const timer = window.setInterval(() => load({ silent: true }), 10000);
    return () => window.clearInterval(timer);
  }, [load]);

  const actionTone = (action) => {
    const value = String(action || "");
    if (/delete|remove|clear|disable/i.test(value)) return "danger";
    if (/create|add|export|complete|enable/i.test(value)) return "success";
    if (/update|status|reopen|edit|patch/i.test(value)) return "info";
    return "muted";
  };
  const hasEntries = !loading && entries.length > 0;

  return (
    <>
      <PageHeader
        icon={History}
        title={t("audit.title")}
        subtitle={t("audit.subtitle")}
        actions={
          <button className="ghost-button" type="button" onClick={() => load()}>
            <RefreshCw size={18} />
            {t("common.refresh")}
          </button>
        }
      />
      <section className="content-wrap vulnerability-report-page">
        <article className="vuln-table-card audit-card" tabIndex={0} aria-label={t("audit.recordsTitle")}>
          <header className="vuln-table-title">
            <div>
              <h2>{t("audit.recordsTitle")}</h2>
              <p>{t("audit.recordsHelp")}</p>
            </div>
            <span className="status-pill">
              <span className="dot success" />
              <span>{t("audit.entryCount", { count: entries.length })}</span>
            </span>
          </header>
          {hasEntries && (
            <div className="audit-head">
              <span>{t("audit.time")}</span>
              <span>{t("audit.action")}</span>
              <span>{t("audit.summary")}</span>
              <span>{t("audit.target")}</span>
              <span>{t("audit.actor")}</span>
            </div>
          )}
          <div className={cn("audit-body", hasEntries && "audit-body-populated")}>
            {loading ? (
              <EmptyState icon={Loader2} title={t("audit.loading")} />
            ) : entries.length === 0 ? (
              <EmptyState icon={History} title={t("audit.emptyTitle")} subtitle={t("audit.emptyBody")} />
            ) : (
              entries.map((entry) => {
                const row = auditRowModel(entry, t("audit.notAvailable"));
                return (
                  <div className="audit-row" key={entry.id}>
                    <time>{formatDateTime(entry.created_at)}</time>
                    <span>
                      <Badge tone={actionTone(entry.action)}>{entry.action}</Badge>
                    </span>
                    <div className="audit-summary-cell">
                      <strong className="audit-evidence-text" title={row.summary}>{row.summary}</strong>
                      {row.detail && <span className="audit-evidence-text" title={row.detail}>{row.detail}</span>}
                    </div>
                    <code className="audit-evidence-text" title={row.target}>{row.target}</code>
                    <span className="audit-actor audit-evidence-text">{row.actor}</span>
                  </div>
                );
              })
            )}
          </div>
        </article>
      </section>
    </>
  );
}

function AuthPage({ onAuthed, setToast }) {
  const { t } = useI18n();
  const [mode, setMode] = useState("login");
  const [form, setForm] = useState({ username: "", password: "", confirm_password: "", captcha_answer: "" });
  const [captcha, setCaptcha] = useState(null);
  const [loading, setLoading] = useState(false);
  const [captchaLoading, setCaptchaLoading] = useState(false);
  const [authMessage, setAuthMessage] = useState(null);
  const [failedAttempts, setFailedAttempts] = useState(0);
  const [cooldownUntil, setCooldownUntil] = useState(0);
  const [clock, setClock] = useState(Date.now());

  const loadCaptcha = useCallback(async () => {
    setCaptchaLoading(true);
    try {
      const data = await apiRequest("/api/auth/captcha");
      setCaptcha(data);
      setForm((prev) => ({ ...prev, captcha_answer: "" }));
    } catch (error) {
      setCaptcha(null);
      throw error;
    } finally {
      setCaptchaLoading(false);
    }
  }, []);

  useEffect(() => {
    loadCaptcha().catch((error) => setToast({ type: "danger", ...toastMessage(error) }));
  }, [loadCaptcha, setToast]);

  useEffect(() => {
    if (!cooldownUntil) return undefined;
    const timer = window.setInterval(() => setClock(Date.now()), 300);
    return () => window.clearInterval(timer);
  }, [cooldownUntil]);

  const isRegister = mode === "register";
  const cooldownSeconds = Math.max(0, Math.ceil((cooldownUntil - clock) / 1000));
  const invalidPasswordLength = isRegister && !isValidPasswordLength(form.password);
  const passwordsMismatch = isRegister && form.confirm_password.length > 0 && form.password !== form.confirm_password;
  const requiredFilled =
    form.username.trim() &&
    form.password &&
    form.captcha_answer.trim() &&
    (!isRegister || form.confirm_password);
  const canSubmit = Boolean(
    requiredFilled && captcha?.captcha_id && !invalidPasswordLength && !passwordsMismatch && !loading && !captchaLoading && cooldownSeconds === 0,
  );
  const submitLabel = loading
    ? isRegister
      ? t("auth.registering")
      : t("auth.loggingIn")
    : cooldownSeconds > 0
      ? t("common.retryAfterSeconds", { count: cooldownSeconds })
      : isRegister
        ? t("auth.register")
        : t("auth.login");

  const updateField = (key, value) => {
    setForm((prev) => ({ ...prev, [key]: value }));
    if (key === "username") {
      setFailedAttempts(0);
      setCooldownUntil(0);
    }
    setAuthMessage(null);
  };

  const switchMode = (nextMode) => {
    setMode(nextMode);
    setAuthMessage(null);
    setLoading(false);
    setFailedAttempts(0);
    setCooldownUntil(0);
    setForm((prev) => ({ ...prev, password: "", confirm_password: "", captcha_answer: "" }));
    loadCaptcha().catch(() => {});
  };

  const submit = async (event) => {
    event.preventDefault();
    if (loading || invalidPasswordLength) return;
    if (!captcha?.captcha_id) {
      setAuthMessage({ type: "warning", title: { messageKey: "auth.captchaNotReady" }, body: { messageKey: "auth.captchaNotReadyBody" } });
      return;
    }
    if (passwordsMismatch) {
      setAuthMessage({ type: "warning", title: { messageKey: "auth.passwordMismatch" }, body: { messageKey: "auth.passwordMismatchBody" } });
      return;
    }
    setAuthMessage({ type: "info", title: { messageKey: isRegister ? "auth.creatingAccount" : "auth.verifying" }, body: { messageKey: "auth.wait" } });
    setLoading(true);
    try {
      await apiRequest(`/api/auth/${isRegister ? "register" : "login"}`, {
        method: "POST",
        body: {
          username: form.username.trim(),
          password: form.password,
          captcha_id: captcha?.captcha_id,
          captcha_answer: form.captcha_answer,
        },
      });
      setFailedAttempts(0);
      setCooldownUntil(0);
      setAuthMessage({ type: "success", title: { messageKey: "auth.verified" }, body: { messageKey: "auth.enteringWorkspace" } });
      await onAuthed();
    } catch (error) {
      setAuthMessage(authErrorDescriptor(error, isRegister));
      if (!isRegister && error?.status === 401) {
        setFailedAttempts((current) => {
          const next = current + 1;
          if (next >= 3) {
            setCooldownUntil(Date.now() + Math.min(10, next * 2) * 1000);
            setClock(Date.now());
          }
          return next;
        });
      }
      await loadCaptcha().catch(() => {});
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="auth-shell">
      <section className="auth-card auth-split-card">
        <aside className="auth-showcase" aria-hidden="true">
          <div className="auth-brand">
            <span className="auth-brand-logo">
              <img src="/static/rabbit-icon.png" alt="" />
            </span>
            <strong>{APP_NAME}</strong>
          </div>
          <div className="auth-hero-visual">
            <span className="cube cube-a" />
            <span className="cube cube-b" />
            <span className="cube cube-c" />
            <span className="orbit-line orbit-a" />
            <span className="orbit-line orbit-b" />
            <img src="/static/rabbit-icon.png" alt="" />
            <span className="shield-badge">
              <CheckCircle2 size={34} />
            </span>
          </div>
          <div className="auth-copy">
            <h2>
              {t("auth.heroLine1")}
              <br />
              <span>{t("auth.heroLine2")}</span>
            </h2>
            <p>{t("auth.heroBody")}</p>
          </div>
          <div className="auth-capabilities">
            <span>
              <ShieldAlert size={16} />
              {t("auth.assetDiscovery")}
            </span>
            <span>
              <CheckCircle2 size={16} />
              {t("auth.vulnerabilityValidation")}
            </span>
            <span>
              <Network size={16} />
              {t("auth.attackSurface")}
            </span>
          </div>
        </aside>

        <main className="auth-form-panel">
          {mode === "register" && (
            <button className="auth-back" type="button" onClick={() => switchMode("login")} disabled={loading}>
              <ArrowLeft size={16} />
              {t("auth.backToLogin")}
            </button>
          )}
          <div className="auth-title align-left">
            <h1>{isRegister ? t("auth.createAccount") : t("auth.welcomeBack")}</h1>
            <p>{isRegister ? t("auth.joinRabbit") : t("auth.continueWorkflow")}</p>
          </div>
          {mode === "login" && (
            <div className="segmented auth-login-tabs">
              <button className="active" type="button">
                {t("auth.accountLogin")}
              </button>
              <button
                type="button"
                onClick={() => setToast({ type: "info", messageKey: "auth.phoneUnavailable" })}
              >
                {t("auth.phoneLogin")}
              </button>
            </div>
          )}
          <div className="auth-security-note">
            <ShieldCheck size={16} />
            <span>{t("auth.securityEnabled")}</span>
          </div>
          {authMessage && (
            <div className={cn("auth-inline-alert", authMessage.type)} role="alert" aria-live="polite">
              {authMessage.type === "success" ? <CheckCircle2 size={18} /> : <AlertCircle size={18} />}
              <div>
                <strong>{resolveLocalizedMessage(authMessage.title, t)}</strong>
                <p>{resolveLocalizedMessage(authMessage.body, t)}</p>
                {!isRegister && failedAttempts > 0 && authMessage.type === "danger" && (
                  <small>{t("auth.failureCount", { count: failedAttempts })}</small>
                )}
              </div>
            </div>
          )}
          <form className="stack-form auth-stack-form" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
            <label>
              <span>{t("auth.username")}</span>
              <input
                autoComplete="username"
                required
                disabled={loading}
                value={form.username}
                onChange={(event) => updateField("username", event.target.value)}
                placeholder={t("auth.usernamePlaceholder")}
              />
            </label>
            <label>
              <span>{t("auth.password")}</span>
              <input
                autoComplete={mode === "login" ? "current-password" : "new-password"}
                type="password"
                required
                disabled={loading}
                value={form.password}
                aria-invalid={Boolean(form.password && invalidPasswordLength)}
                onChange={(event) => updateField("password", event.target.value)}
                placeholder={mode === "login" ? t("auth.passwordPlaceholder") : t("auth.newPasswordPlaceholder")}
              />
              {isRegister && <small className={cn("field-hint", form.password && invalidPasswordLength && "danger")}>{t("password.ruleLength")}</small>}
            </label>
            {mode === "register" && (
              <label>
                <span>{t("auth.confirmPassword")}</span>
                <input
                  autoComplete="new-password"
                  type="password"
                  required
                  disabled={loading}
                  aria-invalid={passwordsMismatch}
                  className={passwordsMismatch ? "input-invalid" : ""}
                  value={form.confirm_password}
                  onChange={(event) => updateField("confirm_password", event.target.value)}
                  placeholder={t("auth.confirmPasswordPlaceholder")}
                />
                {passwordsMismatch && <small className="field-hint danger">{t("auth.passwordsDiffer")}</small>}
              </label>
            )}
            <label>
              <span>{t("auth.captcha")}</span>
              <div className="captcha-row">
                <input
                  required
                  disabled={loading || captchaLoading}
                  inputMode="numeric"
                  value={form.captcha_answer}
                  onChange={(event) => updateField("captcha_answer", event.target.value)}
                  placeholder={t("auth.captchaPlaceholder")}
                />
                <button className="captcha-chip" type="button" onClick={loadCaptcha} disabled={loading || captchaLoading}>
                  {captchaLoading ? t("auth.fetchingCaptcha") : captcha?.question || t("auth.refreshCaptcha")}
                  <RefreshCw className={captchaLoading ? "spin" : ""} size={15} />
                </button>
              </div>
            </label>
            <button className="primary-button auth-submit" type="submit" disabled={!canSubmit}>
              {loading ? <Loader2 className="spin" size={18} /> : <Lock size={18} />}
              {submitLabel}
            </button>
          </form>
          <p className="auth-switch">
            {mode === "login" ? t("auth.noAccount") : t("auth.haveAccount")}
            <button type="button" onClick={() => switchMode(mode === "login" ? "register" : "login")} disabled={loading}>
              {mode === "login" ? t("auth.registerNow") : t("auth.backToLogin")}
            </button>
          </p>
        </main>
      </section>
    </div>
  );
}

function DashboardPage({ runAction, setToast }) {
  const { t, formatDateTime, formatRelative, formatTimeOfDay } = useI18n();
  const [vulnerabilities, setVulnerabilities] = useState([]);
  const [projects, setProjects] = useState([]);
  const [workers, setWorkers] = useState([]);
  const [workerObservability, setWorkerObservability] = useState(null);
  const [loading, setLoading] = useState(true);
  const [lastUpdated, setLastUpdated] = useState(null);
  const [newOpen, setNewOpen] = useState(false);

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!silent) setLoading(true);
    try {
      const [vulnList, projectList, workerList, workerTelemetry] = await Promise.all([
        apiRequest("/api/vulnerabilities"),
        apiRequest("/projects"),
        apiRequest("/api/workers").catch(() => []),
        apiRequest("/api/workers/observability").catch(() => null),
      ]);
      setVulnerabilities(Array.isArray(vulnList) ? vulnList : []);
      setProjects(Array.isArray(projectList) ? projectList : []);
      setWorkers(Array.isArray(workerList) ? workerList : []);
      setWorkerObservability(workerTelemetry);
      setLastUpdated(new Date());
    } catch (error) {
      if (!silent) setToast(pageLoadErrorDescriptor(error, "dashboard.loadFailed"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [setToast]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    const timer = window.setInterval(() => load({ silent: true }), 8000);
    return () => window.clearInterval(timer);
  }, [load]);

  const statusDistribution = useMemo(() => buildStatusDistribution(vulnerabilities), [vulnerabilities]);
  const trendData = useMemo(() => buildVulnerabilityTrend(vulnerabilities), [vulnerabilities]);
  const severityTop = useMemo(() => buildSeverityTop(vulnerabilities), [vulnerabilities]);
  const recentActivity = useMemo(
    () =>
      [...vulnerabilities]
        .sort((a, b) => String(b.discovered_at || "").localeCompare(String(a.discovered_at || "")))
        .slice(0, 5),
    [vulnerabilities],
  );

  const projectCounts = useMemo(() => {
    const total = projects.length;
    const active = projects.filter((project) => project.status === "active").length;
    const running = projects.filter(
      (project) => projectSummaryProgressState(project) === "running",
    ).length;
    const completed = projects.filter((project) => project.status === "completed").length;
    const stopped = projects.filter((project) => project.status === "stopped").length;
    return { total, active, running, completed, stopped };
  }, [projects]);

  const recentProjects = useMemo(
    () =>
      [...projects]
        .sort((a, b) => String(b.updated_at || b.created_at || "").localeCompare(String(a.updated_at || a.created_at || "")))
        .slice(0, 5),
    [projects],
  );

  const workerCounts = useMemo(() => {
    if (workerObservability?.summary) {
      return {
        total: workerObservability.summary.total ?? 0,
        online: workerObservability.summary.online,
        running: workerObservability.summary.busy,
        idle: workerObservability.summary.idle,
        offline: workerObservability.summary.offline,
      };
    }
    const counts = workers.reduce(
      (acc, worker) => {
        acc.total += 1;
        if (worker.status === "unknown") acc.statusAvailable = false;
        if (worker.status === "busy") acc.running += 1;
        if (worker.status === "idle") acc.idle += 1;
        if (worker.status === "idle" || worker.status === "busy") acc.online += 1;
        else if (worker.status === "offline") acc.offline += 1;
        return acc;
      },
      { total: 0, online: 0, running: 0, idle: 0, offline: 0, statusAvailable: true },
    );
    if (!counts.statusAvailable) {
      counts.online = null;
      counts.running = null;
      counts.idle = null;
      counts.offline = null;
    }
    return counts;
  }, [workerObservability, workers]);

  const workerHighlights = useMemo(() => {
    const rank = { busy: 0, idle: 1, offline: 2, disabled: 3, unknown: 4 };
    return [...workers]
      .sort((left, right) => {
        const rankDelta = (rank[left.status] ?? 99) - (rank[right.status] ?? 99);
        if (rankDelta !== 0) return rankDelta;
        return String(left.name || "").localeCompare(String(right.name || ""));
      })
      .slice(0, 5);
  }, [workers]);

  const quickActions = [
    { key: "new", label: t("dashboard.newProject"), desc: t("dashboard.newProjectHelp"), icon: Plus, onClick: () => setNewOpen(true) },
    { key: "vulns", label: t("dashboard.vulnerabilityReports"), desc: t("dashboard.vulnerabilityReportsHelp"), icon: AlertTriangle, onClick: () => go("#/vulnerabilities") },
    { key: "workers", label: t("dashboard.workers"), desc: t("dashboard.workersHelp"), icon: Monitor, onClick: () => go("#/workers") },
    { key: "templates", label: t("dashboard.templates"), desc: t("dashboard.templatesHelp"), icon: FileText, onClick: () => go("#/templates") },
    { key: "audit", label: t("dashboard.auditLog"), desc: t("dashboard.auditLogHelp"), icon: History, onClick: () => go("#/audit") },
  ];

  return (
    <>
      <PageHeader
        icon={Home}
        title={t("dashboard.title")}
        subtitle={t("dashboard.subtitle")}
        actions={
          <>
            <div className="status-pill">
              <span className="dot success" />
              <span>{lastUpdated ? formatTimeOfDay(lastUpdated) : t("dashboard.pendingUpdate")}</span>
            </div>
            <button className="ghost-button" type="button" onClick={() => load()}>
              <RefreshCw size={18} />
              {t("common.refresh")}
            </button>
          </>
        }
      />
      <section className="content-wrap dashboard-shell">
        {loading ? (
          <EmptyState icon={Loader2} title={t("dashboard.loading")} />
        ) : (
          <>
            <div className="metric-grid dashboard-metric-grid">
              <MetricCard
                label={t("dashboard.allProjects")}
                value={projectCounts.total}
                tone="info"
                icon={Folder}
                description={t("dashboard.allProjectsHelp")}
                onClick={() => go("#/projects")}
              />
              <MetricCard
                label={t("dashboard.activeProjects")}
                value={projectCounts.running}
                tone="success"
                icon={Play}
                description={t("dashboard.activeProjectsHelp")}
                onClick={() => queueRoutePreset(PROJECT_PRESET_STORAGE_KEY, { status: "running" }, "#/projects")}
              />
              <MetricCard
                label={t("dashboard.vulnerabilityTotal")}
                value={statusDistribution.total || 0}
                tone="high"
                icon={ShieldAlert}
                description={t("dashboard.vulnerabilityTotalHelp")}
                onClick={() => go("#/vulnerabilities")}
              />
              <MetricCard
                label={t("dashboard.onlineWorkers")}
                value={workerCounts.online ?? t("common.notCollected")}
                tone="violet"
                icon={Monitor}
                description={t("dashboard.onlineWorkersHelp")}
                onClick={() => queueRoutePreset(WORKER_PRESET_STORAGE_KEY, { status: "online" }, "#/workers")}
              />
            </div>
            <div className="dashboard-analytics-grid">
              <VulnerabilityTrend data={trendData} />
              <div className="dashboard-side-stack">
                <VulnerabilityStatusDistribution data={statusDistribution} />
                <SeverityTopList items={severityTop} onSelect={(item) => queueVulnerabilityFocus(item.id)} />
              </div>
            </div>
            <div className="dashboard-ops-grid">
              <section className="vuln-analysis-card dashboard-entity-card">
                <header>
                  <h3>{t("dashboard.projectOverview")}</h3>
                  <span>{t("dashboard.projectCount", { count: projectCounts.total })}</span>
                </header>
                <div className="dashboard-inline-stats">
                  <MiniStat label={t("projectStatus.active")} value={projectCounts.active} />
                  <MiniStat label={t("projectStatus.completed")} value={projectCounts.completed} />
                  <MiniStat label={t("projectStatus.stopped")} value={projectCounts.stopped} />
                </div>
                {recentProjects.length === 0 ? (
                  <p className="analysis-empty">{t("dashboard.noProjectData")}</p>
                ) : (
                  <div className="dashboard-entity-list">
                    {recentProjects.map((project) => {
                      const meta = projectSummaryProgressMeta(t, project);
                      return (
                        <button
                          key={project.id}
                          className="dashboard-entity-item"
                          type="button"
                          onClick={() => go(`#/projects/${project.id}`)}
                        >
                          <div className="dashboard-entity-copy">
                            <strong title={project.title}>{project.title}</strong>
                            <small>
                              {t("dashboard.projectUpdatedAt", {
                                id: project.id,
                                time: formatDateTime(project.updated_at || project.created_at),
                              })}
                            </small>
                          </div>
                          <Badge tone={meta.tone}>{meta.label}</Badge>
                        </button>
                      );
                    })}
                  </div>
                )}
              </section>
              <section className="vuln-analysis-card dashboard-entity-card">
                <header>
                  <h3>{t("dashboard.workerStatus")}</h3>
                  <span>{t("dashboard.workerCount", { count: workerCounts.total })}</span>
                </header>
                <div className="dashboard-inline-stats">
                  <MiniStat label={t("dashboard.online")} value={workerCounts.online ?? t("common.notCollected")} />
                  <MiniStat label={t("workerStatus.busy")} value={workerCounts.running ?? t("common.notCollected")} />
                  <MiniStat label={t("workerStatus.idle")} value={workerCounts.idle ?? t("common.notCollected")} />
                  <MiniStat label={t("workerStatus.offline")} value={workerCounts.offline ?? t("common.notCollected")} />
                </div>
                {workerHighlights.length === 0 ? (
                  <p className="analysis-empty">{t("dashboard.noWorkerData")}</p>
                ) : (
                  <div className="dashboard-entity-list">
                    {workerHighlights.map((worker) => {
                      const meta = workerStatusMeta(t, worker.status);
                      return (
                        <button
                          key={worker.name}
                          className="dashboard-entity-item"
                          type="button"
                          onClick={() => go("#/workers")}
                        >
                          <div className="dashboard-entity-copy">
                            <strong title={worker.name}>{worker.name}</strong>
                            <small title={worker.current_task || ""}>
                              {worker.current_task
                                ? clampText(worker.current_task, 56)
                                : t("dashboard.lastHeartbeat", { time: formatRelative(worker.last_heartbeat_seconds_ago) })}
                            </small>
                          </div>
                          <Badge tone={meta.tone}>{meta.label}</Badge>
                        </button>
                      );
                    })}
                  </div>
                )}
              </section>
            </div>
            <div className="dashboard-bottom-grid">
              <section className="vuln-analysis-card dashboard-activity-card">
                <header>
                  <h3>{t("dashboard.recentActivity")}</h3>
                  <span>{t("dashboard.latestDiscoveries")}</span>
                </header>
                {recentActivity.length === 0 ? (
                  <p className="analysis-empty">{t("dashboard.noVulnerabilityActivity")}</p>
                ) : (
                  <div className="dashboard-activity-list">
                    {recentActivity.map((item) => {
                      const meta = severityMeta(t, item.severity);
                      return (
                        <button
                          key={`activity-${item.id}`}
                          className="dashboard-activity-item"
                          type="button"
                          onClick={() => queueVulnerabilityFocus(item.id)}
                        >
                          <div className="dashboard-activity-head">
                            <Badge tone={meta.tone}>{meta.label}</Badge>
                            <code>{item.fact_id}</code>
                          </div>
                          <strong title={item.title}>{item.title}</strong>
                          <p>
                            {t("dashboard.activityMeta", {
                              project: item.project_name,
                              time: formatDateTime(item.discovered_at),
                            })}
                          </p>
                        </button>
                      );
                    })}
                  </div>
                )}
              </section>
              <section className="vuln-analysis-card dashboard-quick-card">
                <header>
                  <h3>{t("dashboard.quickAccess")}</h3>
                  <span>{t("dashboard.commonDestinations")}</span>
                </header>
                <div className="quick-action-grid">
                  {quickActions.map((action) => (
                    <button
                      key={action.key}
                      className={cn("quick-action", action.key)}
                      type="button"
                      onClick={action.onClick}
                    >
                      <span className="quick-action-chip">
                        <action.icon size={20} />
                      </span>
                      <span className="quick-action-text">
                        <strong>{action.label}</strong>
                        <small>{action.desc}</small>
                      </span>
                      <ChevronRight size={18} />
                    </button>
                  ))}
                </div>
              </section>
            </div>
          </>
        )}
      </section>
      {newOpen && (
        <NewProjectModal
          onClose={() => setNewOpen(false)}
          onCreated={(projectId) => {
            setNewOpen(false);
            go(`#/projects/${projectId}`);
          }}
          runAction={runAction}
        />
      )}
    </>
  );
}

function ProjectsPage({
  actorId,
  authController,
  statusController,
  submitProjectStatus,
  statusRefreshRegistry,
  publishStatusRefresh,
  runAction,
  setToast,
  confirmAction,
}) {
  const { t } = useI18n();
  const [projects, setProjects] = useState([]);
  const projectsRef = useRef(projects);
  const [listReadTerminal, setListReadTerminal] = useState(false);
  const [campaignByProjectId, setCampaignByProjectId] = useState({});
  const [campaignLoadingByProjectId, setCampaignLoadingByProjectId] = useState({});
  const [loading, setLoading] = useState(true);
  const [newOpen, setNewOpen] = useState(false);
  const [reopenTarget, setReopenTarget] = useState(null);
  const [statusFilter, setStatusFilter] = useState("all");
  const [searchTerm, setSearchTerm] = useState("");
  const [pageSize, setPageSize] = useState(10);
  const [page, setPage] = useState(1);
  const projectViewGeneration = useRef(0);
  const [projectReadGate] = useState(createSerialReadGate);
  const statusRefreshSequence = statusRefreshRegistry.getActorSequence(actorId);
  const lastStatusRefreshSequence = useRef(statusRefreshSequence);
  const listConfirmationSequence = useRef(0);
  const isListStale = () =>
    listConfirmationSequence.current !== statusRefreshRegistry.getActorConfirmationSequence(actorId);

  const load = useCallback(({ silent = false } = {}) => {
    const snapshot = authController.capture();
    const generation = projectViewGeneration.current;
    const isCurrentRequest = () =>
      projectViewGeneration.current === generation
      && snapshot.actorId === actorId
      && authController.isCurrent(snapshot);
    return projectReadGate.run(async () => {
      if (!isCurrentRequest()) return;
      if (!silent) {
        setLoading(true);
        setCampaignByProjectId({});
        setCampaignLoadingByProjectId({});
      }
      try {
        // A GET already in flight at confirmation can update the cards, but not authorize them.
        const confirmationAtIssue = statusRefreshRegistry.getActorConfirmationSequence(actorId);
        const nextProjects = await requestProjectRead("/projects");
        if (isCurrentRequest()) {
          projectsRef.current = nextProjects;
          listConfirmationSequence.current = confirmationAtIssue;
          setProjects(nextProjects);
          setListReadTerminal(false);
        }
      } catch (error) {
        if (isCurrentRequest()) {
          setListReadTerminal(isTerminalProjectReadStatus(error?.status));
          if (!silent) setToast(pageLoadErrorDescriptor(error, "projects.loadFailed"));
        }
      } finally {
        if (isCurrentRequest()) setLoading(false);
      }
    });
  }, [actorId, authController, projectReadGate, setToast, statusRefreshRegistry]);

  useEffect(() => {
    load();
    return () => {
      projectViewGeneration.current += 1;
      projectsRef.current = [];
    };
  }, [load]);

  useEffect(() => {
    if (statusRefreshSequence === lastStatusRefreshSequence.current) return;
    lastStatusRefreshSequence.current = statusRefreshSequence;
    load();
  }, [load, statusRefreshSequence]);

  const listStale = isListStale();
  useEffect(() => {
    if (loading || listReadTerminal || !listStale) return undefined;
    return startSerialRefresh(() => projectReadGate.current ?? load({ silent: true }));
  }, [listReadTerminal, listStale, load, loading, projectReadGate]);

  useEffect(() => {
    const preset = consumeRoutePreset(PROJECT_PRESET_STORAGE_KEY);
    if (preset?.status) setStatusFilter(String(preset.status));
  }, []);

  const counts = useMemo(() => projectSummaryCounts(projects), [projects]);
  const filteredProjects = useMemo(() => {
    const keyword = searchTerm.trim().toLowerCase();
    return projects.filter((project) => {
      if (
        statusFilter !== "all"
        && projectSummaryProgressState(project) !== statusFilter
      ) return false;
      if (keyword) {
        const blob = [project.title, project.id, project.decide?.worker, project.decide?.trigger]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();
        if (!blob.includes(keyword)) return false;
      }
      return true;
    });
  }, [projects, searchTerm, statusFilter]);
  const totalPages = Math.max(1, Math.ceil(filteredProjects.length / pageSize));
  const visibleProjects = useMemo(() => {
    const start = (page - 1) * pageSize;
    return filteredProjects.slice(start, start + pageSize);
  }, [filteredProjects, page, pageSize]);

  // Campaign prefetch depends only on the stable visible project identity,
  // not the state maps it updates, so its own updates cannot restart the load.
  const visibleProjectKey = visibleProjects.map((p) => `${p.id}:${p.status}`).join(",");
  useEffect(() => {
    if (!visibleProjectKey) return undefined;
    const ids = visibleProjects.map((p) => p.id);

    let cancelled = false;
    setCampaignLoadingByProjectId((current) => {
      const next = { ...current };
      ids.forEach((id) => {
        next[id] = true;
      });
      return next;
    });

    Promise.all(
      visibleProjects.map(async (project) => {
        try {
          // Race against a timeout so a hung endpoint can never lock the card.
          const campaign = await Promise.race([
            apiRequest(`/api/projects/${project.id}/campaign`),
            new Promise((resolve) => setTimeout(() => resolve(null), 8000)),
          ]);
          return [project.id, campaign];
        } catch {
          return [project.id, null];
        }
      }),
    ).then((entries) => {
      if (cancelled) return;
      setCampaignByProjectId((current) => ({
        ...current,
        ...Object.fromEntries(entries),
      }));
      setCampaignLoadingByProjectId((current) => {
        const next = { ...current };
        ids.forEach((id) => {
          delete next[id];
        });
        return next;
      });
    });

    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [visibleProjectKey]);

  useEffect(() => {
    setPage((current) => Math.min(current, totalPages));
  }, [totalPages]);

  useEffect(() => {
    setPage(1);
  }, [pageSize, searchTerm, statusFilter]);

  const projectTabs = [
    { key: "all", label: t("projects.all"), tone: "info" },
    { key: "running", label: t("projects.running"), tone: "success" },
    { key: "ready", label: t("projects.waiting"), tone: "info" },
    { key: "completed", label: t("projects.completed"), tone: "info" },
    { key: "stopped", label: t("projects.stopped"), tone: "warning" },
  ];

  const listActionBlockReason = (project, action) =>
    projectListActionBlockReason(project, action, isListStale());

  const deleteProject = async (project) => {
    const ok = await confirmAction({
      title: { messageKey: "projects.deleteTitle" },
      message: { messageKey: "projects.deleteMessage", messageParams: { title: project.title } },
      tone: "danger",
      confirmLabel: { messageKey: "projects.deleteConfirm" },
    });
    if (!ok) return;
    const currentProject = projectsRef.current.find((candidate) => candidate.id === project.id);
    const blocked = currentProject
      ? listActionBlockReason(currentProject, "delete")
      : { messageKey: "workspace.unavailable" };
    if (blocked) {
      setToast({ type: "danger", ...blocked });
      return;
    }
    const snapshot = authController.capture();
    await executeAuthFencedDelete(authController, snapshot, {
      actorId,
      projectId: currentProject.id,
      send: () => apiRequest(`/projects/${currentProject.id}`, { method: "DELETE" }),
      discard: (originActorId, originProjectId) =>
        statusController.discard(originActorId, originProjectId),
      onCurrentSuccess: async () => {
        setToast({ type: "success", messageKey: "projects.deleted" });
        await load();
      },
      onCurrentError: (error) => {
        setToast({
          type: "danger",
          ...toastMessage(error, { messageKey: "common.operationFailed" }),
        });
      },
    });
  };

  const stopProject = async (project) => {
    const ok = await confirmAction({
      title: { messageKey: "projects.stopConfirmTitle" },
      message: { messageKey: "projects.stopConfirmMessage" },
      confirmLabel: { messageKey: "projects.stop" },
      tone: "danger",
    });
    if (!ok) return false;
    const command = statusController.create(
      actorId,
      project.id,
      "stopped",
    );
    if (command) return submitProjectStatus(command);
    return false;
  };

  const reopenProject = (project) => {
    setReopenTarget(project);
  };

  const submitReopen = async (description) => {
    if (!reopenTarget) return;
    const currentProject = projectsRef.current.find((candidate) => candidate.id === reopenTarget.id);
    const blocked = listActionBlockReason(currentProject, "reopen");
    if (blocked) {
      setToast({ type: "danger", ...blocked });
      return;
    }
    if (!currentProject || currentProject.status !== "completed") {
      setToast({ type: "danger", messageKey: "common.operationFailed" });
      return;
    }
    const snapshot = authController.capture();
    if (snapshot.actorId !== actorId || !authController.isCurrent(snapshot)) return;
    const request = buildProjectReopenRequest(currentProject.id, description);
    await runAction({ messageKey: "projects.reopened" }, () => apiRequest(request.path, request.options));
    if (!authController.isCurrent(snapshot)) return;
    publishStatusRefresh(snapshot, currentProject.id, { confirmed: true });
    setReopenTarget(null);
  };

  return (
    <>
      <PageHeader
        icon={Folder}
        title={t("projects.title")}
        subtitle={t("projects.subtitle")}
        actions={
          <>
            <div className="status-pill project-running-pill">
              <span className="dot success" />
              <span>{t("projects.activeCount", { count: counts.byStatus.active })}</span>
            </div>
            <button className="primary-button compact" type="button" onClick={() => setNewOpen(true)}>
              <Plus size={18} />
              {t("projects.new")}
            </button>
            <button className="primary-outline compact" type="button" onClick={load}>
              <RefreshCw size={18} />
              {t("common.refresh")}
            </button>
          </>
        }
      />
      <section className="content-wrap project-dashboard-page">
        <div className="project-summary-grid">
          <ProjectSummaryCard
            label={t("projects.allSummary")}
            value={counts.total}
            description={t("projects.allSummaryHelp")}
            tone="blue"
            icon={Folder}
          />
          <ProjectSummaryCard
            label={t("projects.active")}
            value={counts.byStatus.active}
            description={t("projects.activeSummaryHelp")}
            tone="green"
            icon={Play}
          />
          <ProjectSummaryCard
            label={t("projects.completed")}
            value={counts.byStatus.completed}
            description={t("projects.completedSummaryHelp")}
            tone="slate"
            icon={CheckCircle2}
          />
          <ProjectSummaryCard
            label={t("projects.stopped")}
            value={counts.byStatus.stopped}
            description={t("projects.stoppedSummaryHelp")}
            tone="violet"
            icon={Pause}
          />
        </div>
        <div className="project-toolbar">
          <div className="project-filter-tabs" role="tablist" aria-label={t("projects.statusFilter")}>
            {projectTabs.map((tab) => (
              <button
                key={tab.key}
                type="button"
                role="tab"
                aria-selected={statusFilter === tab.key}
                className={cn("project-filter-tab", statusFilter === tab.key && "active", tab.tone)}
                onClick={() => setStatusFilter(tab.key)}
              >
                <span>{tab.label}</span>
                <strong>{tab.key === "all" ? counts.total : counts.byProgress[tab.key]}</strong>
              </button>
            ))}
          </div>
          <label className="project-search">
            <Search size={15} />
            <input
              value={searchTerm}
              onChange={(event) => setSearchTerm(event.target.value)}
              placeholder={t("projects.searchPlaceholder")}
            />
          </label>
        </div>
        {loading ? (
          <EmptyState icon={Loader2} title={t("projects.loading")} />
        ) : filteredProjects.length === 0 ? (
          <EmptyState
            icon={Folder}
            title={projects.length === 0 ? t("projects.empty") : t("projects.noMatches")}
            subtitle={projects.length === 0 ? t("projects.emptyHelp") : t("projects.noMatchesHelp")}
            action={
              <button className="primary-button compact" type="button" onClick={() => setNewOpen(true)}>
                <Plus size={18} />
                {t("projects.new")}
              </button>
            }
          />
        ) : (
          <>
            <div className="project-grid project-grid-redesigned">
            {visibleProjects.map((project) => {
              const pendingStatus = statusController.getPending(actorId, project.id);
              return (
                <ProjectCard
                  key={project.id}
                  project={project}
                  listStale={listStale}
                  campaign={campaignByProjectId[project.id]}
                  campaignLoading={Boolean(campaignLoadingByProjectId[project.id])}
                  pendingStatus={pendingStatus}
                  statusInFlight={statusController.isInFlight(actorId, project.id)}
                  onDelete={() => deleteProject(project)}
                  onStop={() => stopProject(project)}
                  onResume={() => go(`#/projects/${project.id}`)}
                  onRetryStatus={() => submitProjectStatus(
                    statusController.getPending(actorId, project.id),
                  )}
                  onReopen={() => reopenProject(project)}
                />
              );
            })}
            </div>
            <div className="project-list-footer">
              <span>
                {filteredProjects.length !== projects.length
                  ? t("projects.filteredListCount", {
                    count: filteredProjects.length,
                    total: projects.length,
                  })
                  : t("projects.listCount", { count: filteredProjects.length })}
              </span>
              <div className="project-list-footer-controls">
                <label className="pagination-size">
                  <select
                    value={pageSize}
                    onChange={(event) => {
                      setPageSize(Number(event.target.value) || 10);
                      setPage(1);
                    }}
                  >
                    <option value="10">{t("projects.itemsPerPage", { count: 10 })}</option>
                    <option value="20">{t("projects.itemsPerPage", { count: 20 })}</option>
                    <option value="50">{t("projects.itemsPerPage", { count: 50 })}</option>
                  </select>
                </label>
                <div className="pagination project-pagination">
                  <button
                    type="button"
                    className="nav"
                    disabled={page <= 1}
                    onClick={() => setPage((current) => Math.max(1, current - 1))}
                  >
                    <ChevronLeft size={16} />
                    {t("projects.previousPage")}
                  </button>
                  <button type="button" className="active">
                    {page} / {totalPages}
                  </button>
                  <button
                    type="button"
                    className="nav"
                    disabled={page >= totalPages}
                    onClick={() => setPage((current) => Math.min(totalPages, current + 1))}
                  >
                    {t("projects.nextPage")}
                    <ChevronRight size={16} />
                  </button>
                </div>
              </div>
            </div>
          </>
        )}
      </section>
      {newOpen && (
        <NewProjectModal
          onClose={() => setNewOpen(false)}
          onCreated={(projectId) => {
            setNewOpen(false);
            go(`#/projects/${projectId}`);
          }}
          runAction={runAction}
        />
      )}
      {reopenTarget && (
        <TextActionModal
          title={t("projects.reopenTitle", { title: reopenTarget.title })}
          label={t("projects.reopenReason")}
          placeholder={t("projects.reopenPlaceholder")}
          defaultValue={PROJECT_REOPEN_DESCRIPTION_SEED}
          submitLabel={t("projects.reopenSubmit")}
          cancelLabel={t("common.cancel")}
          onClose={() => setReopenTarget(null)}
          onSubmit={submitReopen}
        />
      )}
    </>
  );
}

function ProjectCard({
  project,
  listStale,
  campaign,
  campaignLoading,
  pendingStatus,
  statusInFlight,
  onDelete,
  onStop,
  onResume,
  onRetryStatus,
  onReopen,
}) {
  const { t, formatDateTime } = useI18n();
  const evidence = projectCardEvidenceModel(project);
  const statusMeta = projectSummaryProgressMeta(t, project);
  const updatedAt = formatDateTime(project.updated_at || project.created_at);
  const pendingActionLabel = pendingStatus?.targetStatus === "stopped"
    ? t("projects.stopAction")
    : pendingStatus?.targetStatus === "active"
      ? t("projects.resumeAction")
      : pendingStatus?.targetStatus;
  const reopenBlock = projectListActionBlockReason(project, "reopen", listStale);
  const deleteBlock = projectListActionBlockReason(project, "delete", listStale);
  return (
    <article className="project-card">
      <div className="project-card-head">
        <button className="project-open" type="button" onClick={() => go(`#/projects/${project.id}`)}>
          <span className="project-folder">
            <Folder size={24} />
          </span>
          <span className="project-main">
            <span className="project-title-row">
              <strong>{evidence.title}</strong>
              <Badge tone={statusMeta.tone}>{statusMeta.label}</Badge>
            </span>
            <span className="project-sub">
              {t("projects.createdAt", {
                id: evidence.id,
                time: formatDateTime(project.created_at),
              })}
            </span>
          </span>
        </button>
        <details className="project-more-menu">
          <summary aria-label={t("projects.moreActions")}>
            <MoreVertical size={18} />
          </summary>
          <div className="project-more-panel">
            <button type="button" onClick={() => go(`#/projects/${project.id}`)}>
              <Eye size={15} />
              {t("projects.openProject")}
            </button>
            {pendingStatus ? (
              <button type="button" disabled={statusInFlight} onClick={onRetryStatus}>
                {statusInFlight ? <Loader2 className="spin" size={15} /> : <RefreshCw size={15} />}
                {statusInFlight
                  ? t("projects.retryingOriginalStatusCommand")
                  : t("projects.retryStatusCommand", { action: pendingActionLabel })}
              </button>
            ) : (
              <>
                {project.status === "active" && (
                  <button type="button" onClick={onStop}>
                    <Square size={15} />
                    {t("projects.stopProject")}
                  </button>
                )}
                {project.status === "stopped" && (
                  <button type="button" onClick={onResume}>
                    <Play size={15} />
                    {t("projects.resumeProject")}
                  </button>
                )}
                {project.status === "completed" && (
                  <button
                    type="button"
                    onClick={onReopen}
                    disabled={Boolean(reopenBlock)}
                    title={reopenBlock && resolveLocalizedMessage(reopenBlock, t)}
                  >
                    <RefreshCw size={15} />
                    {t("projects.reopenProject")}
                  </button>
                )}
              </>
            )}
            <button
              type="button"
              className="danger"
              onClick={onDelete}
              disabled={Boolean(deleteBlock)}
              title={deleteBlock && resolveLocalizedMessage(deleteBlock, t)}
            >
              <Trash2 size={15} />
              {t("projects.deleteProject")}
            </button>
          </div>
        </details>
      </div>
      <div className="project-stats">
        <MiniStat label={t("projects.facts")} value={project.fact_count} />
        <MiniStat label={t("projects.steps")} value={project.step_count} />
        <MiniStat label={t("projects.working")} value={project.working_step_count} />
      </div>
      <div className="project-meta-row">
        <div>
          <span>
            <User size={14} />
            {t("projects.owner")}
          </span>
          <strong>{t("common.notSet")}</strong>
        </div>
        <div>
          <span>
            <CalendarDays size={14} />
            {t("projects.updatedAt")}
          </span>
          <strong>{updatedAt}</strong>
        </div>
        <div>
          <span>
            <Tag size={14} />
            {t("projects.tags")}
          </span>
          <strong>{t("common.notSet")}</strong>
        </div>
      </div>
      <ProjectCampaignPreview campaign={campaign} loading={campaignLoading} />
      {project.decide && (
        <div className="decide-strip project-decide-strip">
          <Activity size={16} />
          <span>{evidence.worker}</span>
          <span>{evidence.trigger}</span>
        </div>
      )}
      <div className="card-actions project-action-row">
        <button className="ghost-button compact project-action-button" type="button" onClick={() => go(`#/projects/${project.id}`)}>
          <Eye size={16} />
          {t("projects.open")}
        </button>
        {pendingStatus ? (
          <button
            className="ghost-button compact warning project-action-button"
            type="button"
            disabled={statusInFlight}
            onClick={onRetryStatus}
          >
            {statusInFlight ? <Loader2 className="spin" size={16} /> : <RefreshCw size={16} />}
            {statusInFlight
              ? t("projects.retrying")
              : t("projects.retryStatus", { action: pendingActionLabel })}
          </button>
        ) : (
          <>
            {project.status === "active" && (
              <button className="ghost-button compact warning project-action-button" type="button" onClick={onStop}>
                <Square size={16} />
                {t("projects.stop")}
              </button>
            )}
            {project.status === "stopped" && (
              <button className="ghost-button compact project-action-button" type="button" onClick={onResume}>
                <Play size={16} />
                {t("projects.resume")}
              </button>
            )}
            {project.status === "completed" && (
              <button
                className="ghost-button compact project-action-button"
                type="button"
                onClick={onReopen}
                disabled={Boolean(reopenBlock)}
                title={reopenBlock && resolveLocalizedMessage(reopenBlock, t)}
              >
                <RefreshCw size={16} />
                {t("projects.reopen")}
              </button>
            )}
          </>
        )}
        <button
          className="ghost-button compact danger project-action-button"
          type="button"
          onClick={onDelete}
          disabled={Boolean(deleteBlock)}
          title={deleteBlock && resolveLocalizedMessage(deleteBlock, t)}
        >
          <Trash2 size={16} />
          {t("projects.delete")}
        </button>
      </div>
    </article>
  );
}

function ProjectCampaignPreview({ campaign, loading }) {
  const { t } = useI18n();
  if (loading) {
    return (
      <section className="project-briefing loading" aria-live="polite">
        <div className="project-briefing-head">
          <span className="project-briefing-kicker">{t("projects.campaignHeading")}</span>
          <span className="project-briefing-loading">
            <Loader2 size={13} className="spin" />
            {t("projects.campaignSummarizing")}
          </span>
        </div>
        <p className="project-briefing-lead">{t("projects.campaignLoadingHelp")}</p>
      </section>
    );
  }

  if (!campaign) {
    return (
      <section className="project-briefing empty">
        <div className="project-briefing-head">
          <span className="project-briefing-kicker">{t("projects.campaignHeading")}</span>
          <Badge tone="muted">{t("projects.campaignUnavailable")}</Badge>
        </div>
        <p className="project-briefing-lead">{t("projects.campaignUnavailableHelp")}</p>
      </section>
    );
  }

  const evidence = projectCampaignEvidenceModel(campaign);
  const goalMeta = goalStatusMeta(t, campaign.goal_status);

  return (
    <section className="project-briefing">
      <div className="project-briefing-head">
        <span className="project-briefing-kicker">{t("projects.campaignHeading")}</span>
        <div className="project-briefing-badges">
          <Badge tone={goalMeta.tone}>{goalMeta.label}</Badge>
          {campaign.counts.high_value_vulnerabilities > 0 && (
            <span className="project-briefing-chip">
              {t("projects.highValueCount", { count: campaign.counts.high_value_vulnerabilities })}
            </span>
          )}
        </div>
      </div>
      <p className="project-briefing-lead" title={evidence.lead}>
        {evidence.lead}
      </p>
      <div className="project-briefing-meta">
        <span>{t("projects.openStepCount", { count: campaign.counts.open_steps })}</span>
        <span>{t("projects.blockerCount", { count: campaign.blockers.length })}</span>
        <span>{t("projects.nextStepCount", { count: campaign.next_steps.length })}</span>
      </div>
    </section>
  );
}

function NewProjectModal({ onClose, onCreated, runAction, initial = null }) {
  const { t } = useI18n();
  const [form, setForm] = useState({
    title: initial?.title || "",
    origin: initial?.origin || "",
    goal: initial?.goal || "",
    hints: initial?.hints?.map((hint) => hint.content).join("\n") || "",
  });
  const [saving, setSaving] = useState(false);
  const pendingSubmission = useRef(null);

  const submit = async (event) => {
    event.preventDefault();
    const body = buildProjectCreateBody(form);
    pendingSubmission.current = prepareProjectSubmission(pendingSubmission.current, body);
    setSaving(true);
    try {
      const detail = await runAction({ messageKey: "projects.created" }, () =>
        apiRequest("/projects", {
          method: "POST",
          body,
          headers: { "Idempotency-Key": pendingSubmission.current.key },
          receiptBacked: true,
        }),
      );
      const projectId = projectIdFromCreation(detail);
      pendingSubmission.current = null;
      onCreated(projectId);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal title={t("projects.new")} subtitle={t("projects.createHelp")} onClose={onClose} wide>
      <form className="stack-form modal-body" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <label>
          <span>{t("projects.name")}</span>
          <input value={form.title} onChange={(event) => setForm({ ...form, title: event.target.value })} required />
        </label>
        <div className="two-col">
          <label>
            <span>{t("graph.origin")}</span>
            <textarea
              value={form.origin}
              onChange={(event) => setForm({ ...form, origin: event.target.value })}
              rows={6}
              required
            />
          </label>
          <label>
            <span>{t("graph.goal")}</span>
            <textarea
              value={form.goal}
              onChange={(event) => setForm({ ...form, goal: event.target.value })}
              rows={6}
              required
            />
          </label>
        </div>
        <label>
          <span>{t("projects.initialHints")}</span>
          <textarea
            value={form.hints}
            onChange={(event) => setForm({ ...form, hints: event.target.value })}
            rows={4}
            placeholder={t("projects.initialHintsPlaceholder")}
          />
        </label>
        <div className="modal-footer">
          <button className="ghost-button" type="button" onClick={onClose}>
            {t("common.cancel")}
          </button>
          <button className="primary-button compact" type="submit" disabled={saving}>
            {saving ? <Loader2 className="spin" size={18} /> : <Plus size={18} />}
            {t("projects.create")}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function ProjectResultsPanel({
  project,
  results,
  facts,
  steps,
  completedGoals,
  keyFindings,
  onExport,
  onViewFact,
  onCurate = null,
  curating = false,
}) {
  const { t } = useI18n();
  const [expandedGoals, setExpandedGoals] = useState(() => new Set());
  const [expandedFindings, setExpandedFindings] = useState(() => new Set());
  const [panelOpenOverride, setPanelOpenOverride] = useState(null);

  const toggleExpanded = (setter, id) => {
    setter((current) => {
      const next = new Set(current);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  };

  const findingMeta = (description) => {
    switch (findingType(description)) {
      case "injection":
        return { Icon: Zap, tone: "danger", label: t("results.findingType.injection") };
      case "credential":
        return { Icon: KeyRound, tone: "credential", label: t("results.findingType.credential") };
      case "xxe":
        return { Icon: Globe, tone: "xxe", label: t("results.findingType.xxe") };
      case "privilege":
        return { Icon: Shield, tone: "privilege", label: t("results.findingType.privilege") };
      case "recon":
        return { Icon: Search, tone: "neutral", label: t("results.findingType.recon") };
      default:
        return { Icon: FileText, tone: "neutral", label: t("results.findingType.observation") };
    }
  };

  const totalSteps = results?.total_steps ?? steps.length;
  const totalFacts = results?.total_facts ?? facts.length;
  const defaultPanelOpen = Math.max(totalFacts, facts.length) <= 20 && keyFindings.length <= 12;
  const panelOpen = panelOpenOverride ?? defaultPanelOpen;
  const factIds = new Set(facts.map((fact) => fact.id));

  return (
    <section className={cn("project-results-panel", !panelOpen && "panel-collapsed")}>
      <header className="project-results-header">
        <button
          className="project-results-toggle"
          type="button"
          aria-expanded={panelOpen}
          onClick={() => setPanelOpenOverride((open) => !(open ?? defaultPanelOpen))}
        >
          <div className="project-results-heading">
            <span className="project-results-status">
              <CheckCircle2 size={16} />
              {t("results.goalCompleted")}
            </span>
            <h2>{project.title || t("results.title")}</h2>
            <div className="results-metrics" aria-label={t("results.metrics")}>
              <span><strong>{totalSteps}</strong><small>{t("results.steps")}</small></span>
              <span><strong>{totalFacts}</strong><small>{t("results.facts")}</small></span>
              <span><strong>{keyFindings.length}</strong><small>{t("results.findings")}</small></span>
            </div>
          </div>
          <ChevronDown className={cn("panel-chevron", panelOpen && "expanded")} size={20} />
        </button>
        <div className="project-results-actions">
          {onCurate && (
            <button
              className="ghost-button compact"
              type="button"
              disabled={curating}
              title={t("results.curateHint")}
              onClick={onCurate}
            >
              {curating ? <Loader2 className="spin" size={16} /> : <Sparkles size={16} />}
              {t(curating ? "results.curating" : "results.curateFindings")}
            </button>
          )}
          <button className="primary-outline compact" type="button" onClick={onExport}>
            <Download size={16} />
            {t("results.exportReport")}
          </button>
        </div>
      </header>

      {panelOpen && (
      <div className="project-results-content">
        <section className="project-results-goals">
          <h3 className="results-section-title"><FileText size={17} />{t("results.summary")}</h3>
          {completedGoals.map((goal, index) => {
            const goalKey = goal.id || index;
            const expanded = expandedGoals.has(goalKey);
            const descriptionId = `result-summary-${index}`;
            return (
              <article className="results-summary-card" key={goalKey}>
                <h4>{goal.description}</h4>
                {goal.completion_description && (
                  <>
                    <p id={descriptionId} className={cn("results-summary-text", !expanded && "collapsed")}>
                      {goal.completion_description}
                    </p>
                    {goal.completion_description.length > 200 && (
                      <button
                        className="results-text-toggle"
                        type="button"
                        aria-expanded={expanded}
                        aria-controls={descriptionId}
                        onClick={() => toggleExpanded(setExpandedGoals, goalKey)}
                      >
                        {expanded ? t("results.collapse") : t("results.expand")}
                        <ChevronDown className={cn(expanded && "expanded")} size={14} />
                      </button>
                    )}
                  </>
                )}
              </article>
            );
          })}
        </section>

        <section className="key-findings">
          <h3 className="results-section-title"><Search size={17} />{t("results.findings")} <span>({keyFindings.length})</span></h3>
          {keyFindings.length > 0 ? (
            <div className="finding-list">
              {keyFindings.map((finding, index) => {
                const findingKey = finding.id ?? index;
                const expanded = expandedFindings.has(findingKey);
                const description = String(finding.description || "");
                const meta = findingMeta(`${finding.title || ""} ${description}`);
                const text = finding.title
                  ? {
                    title: finding.title,
                    body: description,
                    preview: description.slice(0, 150),
                    canExpand: description.length > 150,
                  }
                  : findingText(description);
                const bodyId = `finding-body-${index}`;
                return (
                  <article className="finding-card" key={findingKey}>
                    <header>
                      <span className={cn("finding-badge", meta.tone)}>
                        <meta.Icon size={14} />
                        {meta.label}
                      </span>
                      <span className="finding-id">{finding.id}</span>
                    </header>
                    <p className="finding-title">{text.title}</p>
                    {text.body && (
                      <p id={bodyId} className={cn("finding-body", !expanded && "collapsed")}>
                        {expanded ? text.body : text.preview}
                      </p>
                    )}
                    <div className="finding-actions">
                      {text.canExpand && (
                        <button
                          className="results-text-toggle"
                          type="button"
                          aria-expanded={expanded}
                          aria-controls={bodyId}
                          onClick={() => toggleExpanded(setExpandedFindings, findingKey)}
                        >
                          {expanded ? t("results.less") : t("results.more")}
                          <ChevronDown className={cn(expanded && "expanded")} size={14} />
                        </button>
                      )}
                      {factIds.has(finding.fact_id) && (
                        <button className="finding-fact-link" type="button" onClick={() => onViewFact(finding.fact_id)}>
                          {t("results.viewFact")}
                          <ChevronRight size={14} />
                        </button>
                      )}
                    </div>
                  </article>
                );
              })}
            </div>
          ) : (
            <p className="results-empty">{t("results.noFindings")}</p>
          )}
        </section>
      </div>
      )}
    </section>
  );
}

function ProjectWorkspace({
  projectId,
  actorId,
  authController,
  statusController,
  submitProjectStatus,
  publishStatusRefresh,
  statusRefreshSequence,
  runAction,
  setToast,
  confirmAction,
}) {
  const { t } = useI18n();
  const [detailRequestState, setDetailRequestState] = useState(
    INITIAL_PROJECT_DETAIL_REQUEST_STATE,
  );
  const detail = detailRequestState.value;
  const [campaign, setCampaign] = useState(null);
  const [results, setResults] = useState(null);
  const [timeline, setTimeline] = useState(null);
  const [executionTraces, setExecutionTraces] = useState([]);
  const [executionTraceError, setExecutionTraceError] = useState(null);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState(null);
  const [tab, setTab] = useState("details");
  const [modal, setModal] = useState(null);
  const [sessionViewer, setSessionViewer] = useState(null);
  const [layout, setLayout] = useState("dagre_tb");
  const [graphMode, setGraphMode] = useState(() => {
    try {
      const storage = typeof window !== "undefined" ? getBrowserStorage(window) : null;
      const stored = storage?.getItem(GRAPH_VIEW_MODE_STORAGE_KEY);
      return stored ? normalizeGraphViewMode(stored) : DEFAULT_GRAPH_VIEW_MODE;
    } catch {
      return DEFAULT_GRAPH_VIEW_MODE;
    }
  });
  const [collapsedNodeIds, setCollapsedNodeIds] = useState(() => new Set());
  const [graphSearch, setGraphSearch] = useState("");
  const [searchMatchIndex, setSearchMatchIndex] = useState(0);
  const [curatingFindings, setCuratingFindings] = useState(false);
  const stopStatusPoll = useRef(null);
  const [workspaceReadGate] = useState(createSerialReadGate);
  const [overviewReadGate] = useState(createSerialReadGate);
  const [executionTraceReadGate] = useState(createSerialReadGate);
  const lastWorkspaceProject = useRef(null);
  const workspaceViewGeneration = useRef(0);
  const detailRequestGeneration = useRef(0);
  const overviewRequestGeneration = useRef(0);
  const lastStatusRefreshSequence = useRef(statusRefreshSequence);
  const currentProjectId = useRef(projectId);
  const previousTraceRefreshStatus = useRef(null);
  currentProjectId.current = projectId;
  const pendingStatusSubmission = statusController.getPending(actorId, projectId);
  const statusSubmissionInFlight = statusController.isInFlight(actorId, projectId);

  const loadOverview = useCallback(() => {
    const snapshot = authController.capture();
    const viewGeneration = workspaceViewGeneration.current;
    const generation = ++overviewRequestGeneration.current;
    const isCurrentView = () =>
      workspaceViewGeneration.current === viewGeneration
      && currentProjectId.current === projectId
      && snapshot.actorId === actorId
      && authController.isCurrent(snapshot);
    return overviewReadGate.run(async () => {
      if (!isCurrentView()) return;
      const [nextTimeline, synthesis, projectResults] = await Promise.all([
        requestProjectRead(`/api/projects/${projectId}/timeline`).then(
          (response) => ({ events: Array.isArray(response?.events) ? response.events : [] }),
          (error) => ({ error: errorMessageDescriptor(error, { messageKey: "inspector.timelineLoadFailed" }) }),
        ),
        requestProjectRead(`/api/projects/${projectId}/campaign`).catch(() => null),
        requestProjectRead(`/api/projects/${projectId}/results`).catch(() => null),
      ]);
      if (!isCurrentView() || overviewRequestGeneration.current !== generation) return;
      setTimeline(nextTimeline);
      setCampaign(synthesis);
      setResults(projectResults);
    });
  }, [actorId, authController, overviewReadGate, projectId]);

  const retryOverview = () => {
    if (overviewReadGate.current) return overviewReadGate.current;
    setTimeline(null);
    return loadOverview();
  };

  const load = useCallback(({
    finishLoading = false,
    refreshOverview = true,
    silent = false,
  } = {}) => {
    const requestedProjectId = projectId;
    const snapshot = authController.capture();
    const viewGeneration = workspaceViewGeneration.current;
    const isCurrentView = () =>
      workspaceViewGeneration.current === viewGeneration
      && currentProjectId.current === requestedProjectId
      && snapshot.actorId === actorId
      && authController.isCurrent(snapshot);
    if (!isCurrentView()) return Promise.resolve();
    const generation = ++detailRequestGeneration.current;
    const isCurrentRequest = () => isCurrentView() && detailRequestGeneration.current === generation;
    setDetailRequestState((current) => beginProjectDetailRequest(current, generation));
    return workspaceReadGate.run(async () => {
      if (!isCurrentRequest()) return;
      if (refreshOverview) void loadOverview();
      try {
        const projectDetail = await requestProjectRead(`/projects/${requestedProjectId}`);
        if (!isCurrentRequest()) return;
        setDetailRequestState(completeProjectDetailRequest(projectDetail, generation));
        const currentProject = projectDetail?.project;
        if (currentProject?.id === requestedProjectId) {
          const previousProject = lastWorkspaceProject.current;
          lastWorkspaceProject.current = currentProject;
          if (!refreshOverview && projectBecameInactive(previousProject, currentProject)) {
            void loadOverview();
          }
        }
      } catch (error) {
        if (isCurrentRequest()) {
          setDetailRequestState((current) => failProjectDetailRequest(current, generation, error?.status));
          if (!silent) setToast(pageLoadErrorDescriptor(error, "workspace.loadFailed"));
        }
      } finally {
        if (finishLoading && isCurrentRequest()) setLoading(false);
      }
    });
  }, [actorId, authController, loadOverview, projectId, setToast, workspaceReadGate]);

  const loadExecutionTraces = useCallback(() => {
    const requestedProjectId = projectId;
    const snapshot = authController.capture();
    const viewGeneration = workspaceViewGeneration.current;
    const isCurrentView = () =>
      workspaceViewGeneration.current === viewGeneration
      && currentProjectId.current === requestedProjectId
      && snapshot.actorId === actorId
      && authController.isCurrent(snapshot);
    return executionTraceReadGate.run(async () => {
      if (!isCurrentView()) return;
      try {
        const traces = await requestProjectRead(`/projects/${requestedProjectId}/execution-traces`);
        if (!isCurrentView()) return;
        setExecutionTraces(traces);
        setExecutionTraceError(null);
      } catch (error) {
        if (!isCurrentView()) return;
        setExecutionTraceError(traceLoadErrorDescriptor(error, "trace.listLoadFailed"));
      }
    });
  }, [actorId, authController, executionTraceReadGate, projectId]);

  useEffect(() => {
    setLoading(true);
    setDetailRequestState(INITIAL_PROJECT_DETAIL_REQUEST_STATE);
    setCampaign(null);
    setResults(null);
    setTimeline(null);
    setExecutionTraces([]);
    setExecutionTraceError(null);
    setSelected(null);
    setSessionViewer(null);
    setCollapsedNodeIds(new Set());
    setGraphSearch("");
    setSearchMatchIndex(0);
    setCuratingFindings(false);
    lastWorkspaceProject.current = null;
    previousTraceRefreshStatus.current = null;
    load({ finishLoading: true });
    loadExecutionTraces();
    return () => {
      workspaceViewGeneration.current += 1;
      detailRequestGeneration.current += 1;
      overviewRequestGeneration.current += 1;
    };
  }, [load, loadExecutionTraces]);

  useEffect(() => {
    if (
      loading
      || statusRefreshSequence === lastStatusRefreshSequence.current
    ) return;
    lastStatusRefreshSequence.current = statusRefreshSequence;
    load();
  }, [load, loading, statusRefreshSequence]);

  const viewedStatus = detail?.project?.status;
  const viewedProjectId = detail?.project?.id;
  const detailReadTerminal = isTerminalProjectReadStatus(detailRequestState.httpStatus);
  useEffect(() => {
    if (detailReadTerminal || loading) return undefined;
    const stop = startSerialRefresh(
      () => workspaceReadGate.current ?? load({ refreshOverview: false, silent: true }),
      { delayMs: viewedStatus === "active" ? 5000 : 15000 },
    );
    stopStatusPoll.current = stop;
    return () => {
      stop();
      if (stopStatusPoll.current === stop) stopStatusPoll.current = null;
    };
  }, [detailReadTerminal, load, loading, viewedStatus, workspaceReadGate]);

  useEffect(() => {
    const currentStatus = viewedStatus || null;
    const previousStatus = previousTraceRefreshStatus.current;
    previousTraceRefreshStatus.current = currentStatus;
    if (currentStatus === "active") {
      return startSerialRefresh(() => Promise.all([loadExecutionTraces(), loadOverview()]), { delayMs: 15000 });
    }
    if (
      currentStatus !== "stopped"
      || (previousStatus !== "active" && previousStatus !== null)
    ) return undefined;
    return startBoundedTraceRefresh(loadExecutionTraces);
  }, [viewedStatus, loadExecutionTraces, loadOverview]);

  const project = detail?.project;
  const facts = detail?.facts || [];
  const steps = detail?.steps || [];
  const completedGoals = (results?.goals || detail?.goals || []).filter(
    (goal) => goal.status === "completed",
  );
  const keyFindings = detail?.findings?.length
    ? detail.findings
    : (results?.key_findings || []).map((fact) => ({ ...fact, fact_id: fact.id }));
  const selectedFactIds = selected?.type === "fact" ? [selected.id] : facts.length ? ["origin"] : [];
  const selectedStep = selected?.type === "step" ? steps.find((step) => step.id === selected.id) : null;

  const changeGraphMode = useCallback((nextMode) => {
    const normalized = normalizeGraphViewMode(nextMode);
    setGraphMode(normalized);
    try {
      const storage = typeof window !== "undefined" ? getBrowserStorage(window) : null;
      storage?.setItem(GRAPH_VIEW_MODE_STORAGE_KEY, normalized);
    } catch {
      // Ignore restricted storage environments.
    }
  }, []);

  const toggleCollapseNode = useCallback((nodeId) => {
    if (!nodeId) return;
    setCollapsedNodeIds((prev) => {
      const next = new Set(prev);
      if (next.has(nodeId)) next.delete(nodeId);
      else next.add(nodeId);
      return next;
    });
  }, []);

  const expandAllCollapsed = useCallback(() => {
    setCollapsedNodeIds(new Set());
  }, []);

  const graphView = useMemo(
    () => computeGraphView(detail, t, { mode: graphMode, collapsedIds: collapsedNodeIds }),
    [detail, t, graphMode, collapsedNodeIds],
  );

  const graphSearchResult = useMemo(
    () => searchGraphElements(detail, graphSearch, graphView.visibleNodeIds, graphView.visibleStepIds),
    [detail, graphSearch, graphView.visibleNodeIds, graphView.visibleStepIds],
  );

  const visibleSearchCount = graphSearchResult.visibleMatches.length;
  const activeSearchMatchIndex = visibleSearchCount > 0
    ? ((searchMatchIndex % visibleSearchCount) + visibleSearchCount) % visibleSearchCount
    : 0;
  const activeSearchMatch = visibleSearchCount > 0
    ? graphSearchResult.visibleMatches[activeSearchMatchIndex]
    : null;

  const stepSearchMatch = useCallback((delta) => {
    if (visibleSearchCount === 0) return;
    setSearchMatchIndex((prev) => ((prev + delta) % visibleSearchCount + visibleSearchCount) % visibleSearchCount);
  }, [visibleSearchCount]);

  // If the user selects a node from Inspector that is hidden inside a collapsed
  // subtree, automatically unfold just its collapsed ancestors so it becomes visible.
  useEffect(() => {
    if (!selected?.id || graphMode === "classic" || collapsedNodeIds.size === 0) return;
    let targetNodeId = selected.id;
    if (selected.type === "step") {
      const step = steps.find((item) => item.id === selected.id);
      targetNodeId = step?.to || selected.id;
    } else if (selected.type === "finding") {
      const finding = (detail?.findings || []).find((item) => item.id === selected.id);
      targetNodeId = finding?.fact_id || null;
    }
    if (!targetNodeId || !graphView.hiddenByCollapse.has(targetNodeId)) return;
    const blockedBy = findCollapsedAncestors(targetNodeId, graphView.primaryParentOf, collapsedNodeIds);
    if (blockedBy.length === 0) return;
    setCollapsedNodeIds((prev) => {
      const next = new Set(prev);
      for (const ancestorId of blockedBy) next.delete(ancestorId);
      return next;
    });
  }, [selected, graphMode, collapsedNodeIds, steps, detail, graphView.hiddenByCollapse, graphView.primaryParentOf]);

  const selectedHiddenByLens = useMemo(() => {
    if (!selected?.id || graphMode === "classic" || graphMode === "all") return false;
    if (selected.type === "step") {
      const step = steps.find((item) => item.id === selected.id);
      if (!step) return false;
      const targetId = step.to || step.id;
      return !graphView.visibleStepIds.has(selected.id) && !graphView.keptNodeIds.has(targetId);
    }
    if (selected.type === "finding") {
      const finding = (detail?.findings || []).find((item) => item.id === selected.id);
      if (!finding?.fact_id) return false;
      return !graphView.keptNodeIds.has(finding.fact_id);
    }
    return !graphView.keptNodeIds.has(selected.id);
  }, [selected, graphMode, steps, detail, graphView]);

  const updateTitle = () => {
    setModal("title");
  };

  const submitTitle = async (title) => {
    if (!title || title === project.title) {
      setModal(null);
      return;
    }
    await runAction({ messageKey: "workspace.renamed" }, () =>
      apiRequest(`/projects/${project.id}/title`, { method: "PUT", body: { title } }),
    );
    setModal(null);
    await load();
  };

  const submitStatus = (command) => {
    stopStatusPoll.current?.();
    return submitProjectStatus(command);
  };

  const updateStatus = (targetStatus) => {
    const command = statusController.create(
      actorId,
      project.id,
      targetStatus,
    );
    if (command) return submitStatus(command);
    return false;
  };

  const stopProject = async () => {
    const ok = await confirmAction({
      title: { messageKey: "projects.stopConfirmTitle" },
      message: { messageKey: "projects.stopConfirmMessage" },
      confirmLabel: { messageKey: "projects.stop" },
      tone: "danger",
    });
    if (ok) await updateStatus("stopped");
  };

  const resumeProject = async () => {
    const ok = await confirmAction({
      title: { messageKey: "projects.resumeConfirmTitle" },
      message: { messageKey: "projects.resumeConfirmMessage" },
      confirmLabel: { messageKey: "projects.resume" },
    });
    if (ok) await updateStatus("active");
  };

  const completeProject = async (description) => {
    const snapshot = authController.capture();
    await runAction({ messageKey: "workspace.completed" }, () =>
      apiRequest(`/projects/${project.id}/complete`, {
        method: "POST",
        body: { from: selectedFactIds, worker: HUMAN_WORKER, description },
      }),
    );
    setModal(null);
    publishStatusRefresh(snapshot, project.id, { confirmed: true });
  };

  const reopenProject = async (description) => {
    const snapshot = authController.capture();
    if (snapshot.actorId !== actorId || !authController.isCurrent(snapshot)) return;
    const request = buildProjectReopenRequest(project.id, description);
    await runAction({ messageKey: "projects.reopened" }, () => apiRequest(request.path, request.options));
    if (!authController.isCurrent(snapshot)) return;
    publishStatusRefresh(snapshot, project.id, { confirmed: true });
    setModal(null);
  };

  const deleteProject = async () => {
    const ok = await confirmAction({
      title: { messageKey: "projects.deleteTitle" },
      message: { messageKey: "projects.deleteMessage", messageParams: { title: project.title } },
      tone: "danger",
      confirmLabel: { messageKey: "projects.deleteConfirm" },
    });
    if (!ok) return;
    const snapshot = authController.capture();
    await executeAuthFencedDelete(authController, snapshot, {
      actorId,
      projectId: project.id,
      send: () => apiRequest(`/projects/${project.id}`, { method: "DELETE" }),
      discard: (originActorId, originProjectId) =>
        statusController.discard(originActorId, originProjectId),
      onCurrentSuccess: () => {
        setToast({ type: "success", messageKey: "projects.deleted" });
        go("#/projects");
      },
      onCurrentError: (error) => {
        setToast({ type: "danger", ...toastMessage(error, { messageKey: "common.operationFailed" }) });
      },
    });
  };

  const exportProject = async (format) => {
    await runAction(null, () => downloadFromApi(`/projects/${project.id}/export?format=${format}`, `${project.id}.${format}`));
  };

  const exportResultsReport = async () => {
    await runAction(null, () => downloadFromApi(`/projects/${project.id}/report`, `${project.id}-report.md`));
  };

  const curateProjectFindings = async () => {
    if (curatingFindings || !project?.id) return;
    const snapshot = authController.capture();
    const viewGeneration = workspaceViewGeneration.current;
    const targetProjectId = project.id;
    setCuratingFindings(true);
    try {
      const summary = await apiRequest(`/api/projects/${targetProjectId}/curate`, { method: "POST" });
      if (
        workspaceViewGeneration.current !== viewGeneration
        || currentProjectId.current !== targetProjectId
        || !authController.isCurrent(snapshot)
      ) return;
      setToast({
        type: "success",
        messageKey: "results.curatedSummary",
        messageParams: {
          total: Number(summary?.total_findings || 0),
          canonical: Number(summary?.canonical_count || 0),
          duplicates: Number(summary?.duplicate_count || 0),
        },
      });
    } catch (error) {
      if (
        workspaceViewGeneration.current !== viewGeneration
        || currentProjectId.current !== targetProjectId
        || !authController.isCurrent(snapshot)
      ) return;
      setToast({ type: "danger", ...toastMessage(error, { messageKey: "results.curateFailed" }) });
    } finally {
      if (
        workspaceViewGeneration.current === viewGeneration
        && currentProjectId.current === targetProjectId
        && authController.isCurrent(snapshot)
      ) {
        setCuratingFindings(false);
      }
    }
  };

  if (loading) {
    return <EmptyState icon={Loader2} title={t("workspace.loading")} />;
  }

  if (viewedProjectId !== projectId) {
    return (
      <EmptyState
        icon={AlertTriangle}
        title={t("workspace.unavailable")}
        action={
          <button className="primary-outline" type="button" onClick={() => go("#/projects")}>
            {t("workspace.backToProjects")}
          </button>
        }
      />
    );
  }

  const status = projectStatusMeta(t, project.status);
  const pendingStatusTarget = pendingStatusSubmission?.targetStatus;
  const pendingActionLabel = pendingStatusTarget === "stopped"
    ? t("projects.stopAction")
    : pendingStatusTarget === "active"
      ? t("projects.resumeAction")
      : pendingStatusTarget;

  return (
    <>
      <section className="workspace-header">
        <div className="workspace-identity">
          <button className="icon-button" type="button" aria-label={t("workspace.backToProjects")} onClick={() => go("#/projects")}>
            <ArrowLeft size={20} />
          </button>
          <div className="workspace-title">
            <span className="workspace-project-id">{project.id}</span>
            <button
              className="workspace-project-title"
              type="button"
              onClick={updateTitle}
              title={project.title}
            >
              {project.title}
            </button>
            <Badge tone={status.tone}>{status.label}</Badge>
          </div>
        </div>
        <div className="workspace-actions">
          <div className="status-pill">
            <span>{t("workspace.factCount", { count: facts.length })}</span>
            <span>{t("workspace.stepCount", { count: steps.length })}</span>
          </div>
          {project.decide?.worker && (
            <button
              className="decide-progress-badge"
              type="button"
              title={t("workspace.decideInProgressHint")}
              onClick={() => {
                const activeDecide = executionTraces.find(
                  (item) => item.execution_kind === "decide" && (item.status === "claimed" || item.status === "running"),
                );
                setSessionViewer({
                  projectId: project.id,
                  executionId: activeDecide?.execution_id || null,
                  executionKind: "decide",
                  worker: project.decide.worker,
                  stepId: null,
                  status: activeDecide?.status || "running",
                });
              }}
            >
              <Brain size={14} aria-hidden="true" />
              {t("workspace.decideInProgress")}
            </button>
          )}
          <button className="ghost-button compact" type="button" onClick={() => exportProject("yaml")}>
            <Download size={16} />
            YAML
          </button>
          <button className="ghost-button compact" type="button" onClick={() => exportProject("timeline")}>
            <Clock size={16} />
            {t("workspace.timeline")}
          </button>
          {pendingStatusSubmission ? (
            <button
              className="ghost-button compact warning"
              type="button"
              disabled={statusSubmissionInFlight}
              onClick={() => submitStatus(
                statusController.getPending(actorId, projectId),
              )}
            >
              {statusSubmissionInFlight
                ? <Loader2 className="spin" size={16} />
                : <RefreshCw size={16} />}
              {statusSubmissionInFlight
                ? t("projects.retryingOriginalStatusCommand")
                : t("projects.retryStatusCommand", { action: pendingActionLabel })}
            </button>
          ) : project.status === "active" ? (
            <button className="ghost-button compact warning" type="button" onClick={stopProject}>
              <Square size={16} />
              {t("projects.stop")}
            </button>
          ) : project.status === "stopped" ? (
            <button className="ghost-button compact" type="button" onClick={resumeProject}>
              <Play size={16} />
              {t("projects.resume")}
            </button>
          ) : (
            <button
              className="ghost-button compact"
              type="button"
              onClick={() => setModal("reopen")}
            >
              <RefreshCw size={16} />
              {t("projects.reopen")}
            </button>
          )}
          <button
            className="ghost-button compact danger"
            type="button"
            onClick={deleteProject}
          >
            <Trash2 size={16} />
            {t("projects.delete")}
          </button>
          <button className="ghost-button compact" type="button" onClick={load}>
            <RefreshCw size={16} />
            {t("common.refresh")}
          </button>
        </div>
      </section>
      {project.status === "completed" && (
        <ProjectResultsPanel
          key={project.id}
          project={project}
          results={results}
          facts={facts}
          steps={steps}
          completedGoals={completedGoals}
          keyFindings={keyFindings}
          onExport={exportResultsReport}
          onCurate={curateProjectFindings}
          curating={curatingFindings}
          onViewFact={(factId) => {
            setSelected({ type: "fact", id: factId });
            setTab("details");
          }}
        />
      )}
      <section className="workspace-layout">
        <div className="graph-panel">
          <div className="graph-controls">
          <div className="graph-toolbar">
            <div className="graph-toolbar-group">
              <button className="ghost-button compact" type="button" aria-label={t("workspace.fitGraph")} title={t("workspace.fitGraph")} onClick={() => window.dispatchEvent(new Event("rabbit:fit-graph"))}>
                <Maximize2 size={16} />
              </button>
              <select aria-label={t("workspace.graphLayout")} value={layout} onChange={(event) => setLayout(event.target.value)}>
                <option value="dagre_tb">Dagre ↓</option>
                <option value="dagre_lr">Dagre →</option>
                <option value="klay_tb">Klay ↓</option>
                <option value="klay_lr">Klay →</option>
                <option value="elk_tb">ELK ↓</option>
                <option value="elk_lr">ELK →</option>
              </select>
            </div>
            <div className="graph-lens-group" role="group" aria-label={t("graph.viewMode")}>
              <button
                type="button"
                className={cn("graph-lens-btn", graphMode === "signal" && "active")}
                aria-pressed={graphMode === "signal"}
                title={t("graph.viewSignalHint")}
                onClick={() => changeGraphMode("signal")}
              >
                <span>{t("graph.viewSignal")}</span>
                <span className="graph-lens-count">{graphView.counts.signal}</span>
              </button>
              <button
                type="button"
                className={cn("graph-lens-btn", graphMode === "active" && "active")}
                aria-pressed={graphMode === "active"}
                title={t("graph.viewActiveHint")}
                onClick={() => changeGraphMode("active")}
              >
                <span>{t("graph.viewActive")}</span>
                <span className="graph-lens-count">{graphView.counts.active}</span>
              </button>
              <button
                type="button"
                className={cn("graph-lens-btn", graphMode === "all" && "active")}
                aria-pressed={graphMode === "all"}
                title={t("graph.viewAllHint")}
                onClick={() => changeGraphMode("all")}
              >
                <span>{t("graph.viewAll")}</span>
                <span className="graph-lens-count">{graphView.counts.all}</span>
              </button>
              <button
                type="button"
                className={cn("graph-lens-btn", graphMode === "classic" && "active")}
                aria-pressed={graphMode === "classic"}
                title={t("graph.viewClassicHint")}
                onClick={() => changeGraphMode("classic")}
              >
                <span>{t("graph.viewClassic")}</span>
              </button>
            </div>
            <div className="graph-search">
              <Search size={14} className="graph-search-icon" aria-hidden="true" />
              <input
                type="text"
                value={graphSearch}
                aria-label={t("graph.searchLabel")}
                placeholder={t("graph.searchPlaceholder")}
                onChange={(event) => {
                  setGraphSearch(event.target.value);
                  setSearchMatchIndex(0);
                }}
                onKeyDown={(event) => {
                  if (event.nativeEvent?.isComposing || event.keyCode === 229) return;
                  if (event.key === "Enter") {
                    event.preventDefault();
                    stepSearchMatch(event.shiftKey ? -1 : 1);
                  } else if (event.key === "Escape" && graphSearch) {
                    event.preventDefault();
                    setGraphSearch("");
                    setSearchMatchIndex(0);
                  }
                }}
              />
              {graphSearch.trim() && visibleSearchCount > 0 && (
                <div className="graph-search-nav">
                  <span className="graph-search-count">
                    {activeSearchMatchIndex + 1}/{visibleSearchCount}
                  </span>
                  <button
                    type="button"
                    className="graph-search-step"
                    aria-label={t("graph.searchPrev")}
                    title={t("graph.searchPrev")}
                    onClick={() => stepSearchMatch(-1)}
                  >
                    <ChevronLeft size={13} />
                  </button>
                  <button
                    type="button"
                    className="graph-search-step"
                    aria-label={t("graph.searchNext")}
                    title={t("graph.searchNext")}
                    onClick={() => stepSearchMatch(1)}
                  >
                    <ChevronRight size={13} />
                  </button>
                </div>
              )}
              {graphSearch.trim() && visibleSearchCount === 0 && graphSearchResult.totalMatches > 0 && (
                <button
                  type="button"
                  className="graph-search-expand"
                  onClick={() => {
                    expandAllCollapsed();
                    if (graphMode !== "all" && graphMode !== "classic") {
                      changeGraphMode("all");
                    }
                  }}
                >
                  {t("graph.searchShowAll", { count: graphSearchResult.totalMatches })}
                </button>
              )}
              {graphSearch && (
                <button
                  type="button"
                  className="graph-search-clear"
                  aria-label={t("common.clearSearch")}
                  title={t("common.clearSearch")}
                  onClick={() => {
                    setGraphSearch("");
                    setSearchMatchIndex(0);
                  }}
                >
                  <X size={13} />
                </button>
              )}
            </div>
          </div>
          <div className="graph-actions">
            <button className="primary-outline compact" type="button" onClick={() => setModal("intent")}>
              <Plus size={16} />
              {t("workspace.addStep")}
            </button>
            <button
              className="primary-outline compact success"
              type="button"
              onClick={() => setModal("conclude")}
              disabled={!selectedStep || selectedStep.to}
            >
              <CheckCircle2 size={16} />
              {t("workspace.concludeStep")}
            </button>
            <button className="primary-outline compact warning" type="button" onClick={() => setModal("hint")}>
              <Sparkles size={16} />
              {t("workspace.addHint")}
            </button>
            <button className="primary-outline compact" type="button" onClick={() => setModal("complete")}>
              <ShieldAlert size={16} />
              {t("workspace.completeTitle")}
            </button>
          </div>
          </div>
          <GraphCanvas
            detail={detail}
            selected={selected}
            onSelect={setSelected}
            layout={layout}
            graphView={graphView}
            searchQuery={graphSearch}
            searchMatches={graphSearchResult.visibleMatches}
            activeSearchMatch={activeSearchMatch}
            onToggleCollapse={toggleCollapseNode}
          />
          {((graphMode !== "classic" && graphView.collapsedSummary.collapsedCount > 0)
            || (graphMode === "active" && graphView.activeStepCount === 0)
            || selectedHiddenByLens) && (
            <div className="graph-status-bar">
              {graphMode !== "classic" && graphView.collapsedSummary.collapsedCount > 0 && (
                <div className="graph-status-chip">
                  <span>
                    {t("graph.collapsedSummary", {
                      branches: graphView.collapsedSummary.collapsedCount,
                      nodes: graphView.collapsedSummary.hiddenNodeCount,
                    })}
                  </span>
                  <button type="button" className="graph-status-action" onClick={expandAllCollapsed}>
                    {t("graph.expandAll")}
                  </button>
                </div>
              )}
              {graphMode === "active" && graphView.activeStepCount === 0 && (
                <div className="graph-status-chip">
                  <span>{t("graph.noActiveSteps")}</span>
                  <button type="button" className="graph-status-action" onClick={() => changeGraphMode("signal")}>
                    {t("graph.switchToSignal")}
                  </button>
                </div>
              )}
              {selectedHiddenByLens && (
                <div className="graph-status-chip">
                  <span>{t("graph.selectedHidden")}</span>
                  <button type="button" className="graph-status-action" onClick={() => changeGraphMode("all")}>
                    {t("graph.switchToAll")}
                  </button>
                </div>
              )}
            </div>
          )}
        </div>
        <Inspector
          detail={detail}
          campaign={campaign}
          selected={selected}
          setSelected={setSelected}
          tab={tab}
          setTab={setTab}
          timeline={timeline}
          onRetryOverview={retryOverview}
          executionTraces={executionTraces}
          executionTraceError={executionTraceError}
          onRefresh={load}
          onViewWorkerSession={(target, legacyStepId) => {
            if (target && typeof target === "object") {
              setSessionViewer({ projectId: project.id, ...target });
            } else {
              setSessionViewer({ projectId: project.id, worker: target, stepId: legacyStepId || null });
            }
          }}
          runAction={runAction}
        />
      </section>
      {modal === "intent" && (
        <IntentModal
          fromIds={selectedFactIds}
          facts={facts}
          onClose={() => setModal(null)}
          onSubmit={async (payload) => {
            await runAction({ messageKey: "workspace.stepCreated" }, () =>
              apiRequest(`/projects/${project.id}/steps`, { method: "POST", body: payload }),
            );
            setModal(null);
            await load();
          }}
        />
      )}
      {modal === "conclude" && selectedStep && (
        <TextActionModal
          title={t("workspace.concludeTitle", { id: selectedStep.id })}
          label={t("workspace.resultingFact")}
          onClose={() => setModal(null)}
          onSubmit={async (description) => {
            await runAction({ messageKey: "workspace.stepConcluded" }, () =>
              apiRequest(`/projects/${project.id}/steps/${selectedStep.id}/conclude`, {
                method: "POST",
                body: { worker: selectedStep.worker || HUMAN_WORKER, description },
              }),
            );
            setModal(null);
            await load();
          }}
        />
      )}
      {modal === "hint" && (
        <TextActionModal
          title={t("workspace.addHint")}
          label={t("workspace.hintContent")}
          onClose={() => setModal(null)}
          onSubmit={async (content, submissionKey) => {
            const request = buildProjectHintRequest(project.id, content, submissionKey);
            await runAction({ messageKey: "workspace.hintAdded" }, () => apiRequest(request.path, request.options));
            setModal(null);
            await load();
          }}
        />
      )}
      {modal === "complete" && (
        <TextActionModal
          title={t("workspace.completeTitle")}
          label={t("workspace.completeDescription")}
          onClose={() => setModal(null)}
          onSubmit={completeProject}
        />
      )}
      {modal === "reopen" && (
        <TextActionModal
          title={t("projects.reopenProject")}
          label={t("projects.reopenReason")}
          onClose={() => setModal(null)}
          onSubmit={reopenProject}
        />
      )}
      {modal === "title" && (
        <TextActionModal
          title={t("workspace.renameTitle")}
          label={t("projects.name")}
          multiline={false}
          defaultValue={project.title}
          submitLabel={t("workspace.saveName")}
          onClose={() => setModal(null)}
          onSubmit={submitTitle}
        />
      )}
      {sessionViewer && (
        <WorkerSessionModal
          projectId={sessionViewer.projectId || project.id}
          executionId={sessionViewer.executionId || null}
          executionKind={sessionViewer.executionKind || null}
          workerName={sessionViewer.worker || null}
          stepId={sessionViewer.stepId || null}
          initialStatus={sessionViewer.status || null}
          onClose={() => setSessionViewer(null)}
        />
      )}
    </>
  );
}

const EDGE_LABEL_ZOOM_THRESHOLD = 0.95;

export function GraphCanvas({
  detail,
  selected,
  onSelect,
  layout,
  graphView = null,
  searchQuery = "",
  searchMatches = [],
  activeSearchMatch = null,
  onToggleCollapse = null,
}) {
  const { t } = useI18n();
  const containerRef = useRef(null);
  const cyRef = useRef(null);

  const resolvedView = useMemo(
    () => graphView || computeGraphView(detail, t, { mode: "classic" }),
    [graphView, detail, t],
  );
  const elements = resolvedView.elements;
  const viewMode = resolvedView.mode;
  const projectId = detail?.project?.id || null;

  const resolvedViewRef = useRef(resolvedView);
  resolvedViewRef.current = resolvedView;
  const onToggleCollapseRef = useRef(onToggleCollapse);
  onToggleCollapseRef.current = onToggleCollapse;
  const shouldFitNextLayoutRef = useRef(true);
  const layoutRunningRef = useRef(false);
  const layoutGenRef = useRef(0);
  const activeLayoutRef = useRef(null);
  const pendingFocusRef = useRef(null);
  const programmaticViewportRef = useRef(false);
  const viewportAnimGenRef = useRef(0);
  const userMovedViewportRef = useRef(false);
  const zoomDetailRef = useRef(false);
  const lastCanvasTapKeyRef = useRef(null);
  const lastPannedSelectionKeyRef = useRef(null);
  const lastPannedSearchKeyRef = useRef(null);
  const prevModeRef = useRef(viewMode);
  const prevProjectIdRef = useRef(projectId);

  const syncZoomDetail = useCallback((cy) => {
    if (!cy) return;
    const detailed = cy.zoom() >= EDGE_LABEL_ZOOM_THRESHOLD;
    zoomDetailRef.current = detailed;
    if (detailed) cy.edges(".clean-edge").addClass("zoom-detail");
    else cy.edges(".clean-edge").removeClass("zoom-detail");
  }, []);

  const applyFit = useCallback(() => {
    const cy = cyRef.current;
    if (!cy) return;
    const gen = ++viewportAnimGenRef.current;
    pendingFocusRef.current = null;
    cy.stop(true, false);
    programmaticViewportRef.current = true;
    userMovedViewportRef.current = false;
    try {
      fitFactGraph(cy);
      syncZoomDetail(cy);
    } finally {
      if (viewportAnimGenRef.current === gen) {
        programmaticViewportRef.current = false;
      }
    }
  }, [syncZoomDetail]);

  const animateFocusTarget = useCallback((cy, resolveTarget, minZoom = 0.85) => {
    if (!cy || typeof resolveTarget !== "function") return;
    if (layoutRunningRef.current) {
      pendingFocusRef.current = { resolveTarget, minZoom };
      return;
    }
    const target = resolveTarget(cy);
    if (!target || target.length === 0) return;
    const gen = ++viewportAnimGenRef.current;
    const nextZoom = Math.min(2.2, Math.max(cy.zoom(), minZoom));
    userMovedViewportRef.current = true;
    programmaticViewportRef.current = true;
    cy.stop(true, false);
    cy.animate(
      { center: { eles: target }, zoom: nextZoom },
      {
        duration: 260,
        easing: "ease-out-cubic",
        complete: () => {
          if (viewportAnimGenRef.current !== gen) return;
          programmaticViewportRef.current = false;
          syncZoomDetail(cy);
        },
      },
    );
  }, [syncZoomDetail]);

  const handleLayoutStop = useCallback(() => {
    const cy = cyRef.current;
    layoutRunningRef.current = false;
    if (!cy) return;
    const pending = pendingFocusRef.current;
    if (pending) {
      pendingFocusRef.current = null;
      const shouldFitFallback = shouldFitNextLayoutRef.current;
      shouldFitNextLayoutRef.current = false;
      const target = pending.resolveTarget(cy);
      if (target && target.length > 0) {
        animateFocusTarget(cy, () => target, pending.minZoom);
        return;
      }
      if (shouldFitFallback) {
        applyFit();
      }
      return;
    }
    if (shouldFitNextLayoutRef.current) {
      shouldFitNextLayoutRef.current = false;
      applyFit();
    }
  }, [animateFocusTarget, applyFit]);

  const handleLayoutStopRef = useRef(handleLayoutStop);
  handleLayoutStopRef.current = handleLayoutStop;

  // Full re-layout, used when the user switches layout engine and when
  // updateGraph finds structural changes. Ported from Cairn core layoutOpts().
  const runLayout = useCallback(() => {
    const cy = cyRef.current;
    if (!cy) return;
    const layoutGen = ++layoutGenRef.current;
    if (activeLayoutRef.current) {
      try {
        activeLayoutRef.current.stop();
      } catch {
        // Ignore stop errors from an already-finished layout.
      }
      activeLayoutRef.current = null;
    }
    const layoutTargets = cy.elements().not(".secondary-ref-edge");
    if (layoutTargets.length === 0) {
      layoutRunningRef.current = false;
      pendingFocusRef.current = null;
      return;
    }
    const direction = layout.endsWith("_lr") ? "LR" : "TB";
    const engine = layout.startsWith("elk") ? "elk" : layout.startsWith("klay") ? "klay" : "dagre";
    let options;

    if (engine === "elk") {
      options = {
        name: "elk",
        fit: false,
        padding: 50,
        animate: true,
        animationDuration: 350,
        animationEasing: "ease-in-out-cubic",
        elk: {
          algorithm: "layered",
          "elk.direction": direction === "TB" ? "DOWN" : "RIGHT",
          "elk.aspectRatio": "1.5",
          "elk.layered.nodePlacement.strategy": "BRANDES_KOEPF",
          "elk.spacing.nodeNode": "50",
          "elk.layered.spacing.nodeNodeBetweenLayers": "80",
          "elk.spacing.edgeNode": "25",
          "elk.layered.crossingMinimization.strategy": "LAYER_SWEEP",
          "elk.layered.nodePlacement.bk.fixedAlignment": "BALANCED",
        },
      };
    } else if (engine === "klay") {
      options = {
        name: "klay",
        fit: false,
        padding: 50,
        animate: true,
        animationDuration: 400,
        animationEasing: "ease-in-out-cubic",
        klay: {
          direction: direction === "TB" ? "DOWN" : "RIGHT",
          edgeRouting: "POLYLINE",
          crossingMinimization: "LAYER_SWEEP",
          nodeLayering: "NETWORK_SIMPLEX",
          nodePlacement: "BRANDES_KOEPF",
          separateConnectedComponents: true,
          spacing: direction === "LR" ? 52 : 40,
          inLayerSpacingFactor: direction === "LR" ? 1.15 : 1.0,
          thoroughness: 8,
        },
      };
    } else {
      options = {
        name: "dagre",
        rankDir: direction,
        nodeSep: 60,
        rankSep: 80,
        padding: 50,
        fit: false,
        animate: true,
        animationDuration: 400,
        animationEasing: "ease-in-out-cubic",
      };
    }
    const nextLayout = layoutTargets.layout({
      ...options,
      stop: () => {
        if (layoutGenRef.current !== layoutGen) return;
        activeLayoutRef.current = null;
        handleLayoutStopRef.current();
      },
    });
    activeLayoutRef.current = nextLayout;
    layoutRunningRef.current = true;
    try {
      nextLayout.run();
    } catch {
      if (layoutGenRef.current === layoutGen) {
        activeLayoutRef.current = null;
        layoutRunningRef.current = false;
        pendingFocusRef.current = null;
      }
    }
  }, [layout]);

  // Incremental graph update — ported from Cairn core (index.html updateGraph).
  // Diffs the desired elements against the live cy instance instead of destroying
  // and recreating it, so a 5s poll no longer visually flashes the whole graph.
  const snapshotNodePositions = useCallback(() => {
    const positions = new Map();
    const cy = cyRef.current;
    if (!cy) return positions;
    cy.nodes().forEach((node) => {
      positions.set(node.id(), { x: node.position("x"), y: node.position("y") });
    });
    return positions;
  }, []);

  const anchorPositionFromIds = useCallback(
    (nodeIds, previousPositions, offset = 36) => {
      const cy = cyRef.current;
      const anchors = [];
      for (const nodeId of nodeIds) {
        const existing = cy?.getElementById(nodeId);
        if (existing?.length) {
          anchors.push({ x: existing.position("x"), y: existing.position("y") });
          continue;
        }
        const previous = previousPositions.get(nodeId);
        if (previous) anchors.push(previous);
      }
      if (anchors.length === 0) return null;
      const center = anchors.reduce((acc, pos) => ({ x: acc.x + pos.x, y: acc.y + pos.y }), { x: 0, y: 0 });
      const avg = { x: center.x / anchors.length, y: center.y / anchors.length };
      return layout.endsWith("_lr") ? { x: avg.x + offset, y: avg.y } : { x: avg.x, y: avg.y + offset };
    },
    [layout],
  );

  const initialPositionForNode = useCallback(
    (nodeData, previousPositions) => {
      if (nodeData.sourceIds?.length) {
        return anchorPositionFromIds(nodeData.sourceIds, previousPositions, 40);
      }
      const producer = (detail?.steps || []).find((item) => item.to === nodeData.id);
      return producer ? anchorPositionFromIds(producer.from || [], previousPositions, 44) : null;
    },
    [anchorPositionFromIds, detail?.steps],
  );

  const fadeInFreshElement = useCallback((element) => {
    if (!element || element.length === 0) return;
    element.style("opacity", 0);
    setTimeout(() => {
      if (!element.inside()) return;
      element.animate(
        { style: { opacity: 1 } },
        {
          duration: 500,
          complete: () => {
            if (!element.inside()) return;
            element.removeStyle("opacity");
          },
        },
      );
    }, 30);
  }, []);

  const updateGraph = useCallback(
    (nextElements) => {
      const cy = cyRef.current;
      if (!cy) return;
      const nodes = nextElements.filter((el) => el && el.data && (!el.data.source || !el.data.target));
      const edges = nextElements.filter((el) => el && el.data && el.data.source && el.data.target);
      const wantNodes = new Set(nodes.map((n) => n.data.id));
      const wantEdges = new Set(edges.map((e) => e.data.id));
      const previousPositions = snapshotNodePositions();
      const freshlyAdded = [];
      let structuralChanged = false;

      cy.batch(() => {
        cy.nodes().forEach((n) => {
          if (!wantNodes.has(n.id())) {
            n.remove();
            structuralChanged = true;
          }
        });
        cy.edges().forEach((e) => {
          if (e.hasClass("secondary-ref-edge")) return;
          if (!wantEdges.has(e.id())) {
            e.remove();
            structuralChanged = true;
          }
        });

        for (const n of nodes) {
          const ex = cy.getElementById(n.data.id);
          if (ex.length === 0) {
            const initialPosition = initialPositionForNode(n.data, previousPositions);
            const added = cy.add(initialPosition ? { ...n, position: initialPosition } : n);
            freshlyAdded.push(added);
            structuralChanged = true;
          } else {
            const sizeChanged = ex.data("width") !== n.data.width || ex.data("height") !== n.data.height;
            const dataChanged = sizeChanged ||
              ex.data("nodeType") !== n.data.nodeType ||
              ex.data("label") !== n.data.label ||
              ex.data("description") !== n.data.description ||
              ex.data("status") !== n.data.status ||
              ex.data("worker") !== n.data.worker ||
              ex.data("findingSeverity") !== n.data.findingSeverity ||
              ex.data("findingCount") !== n.data.findingCount ||
              ex.data("collapsed") !== n.data.collapsed ||
              ex.data("hiddenCount") !== n.data.hiddenCount;
            if (dataChanged) {
              ex.data(n.data);
              if (sizeChanged) structuralChanged = true;
            }
            if (n.data.nodeType === "in_progress") ex.addClass("node-active-worker");
            else ex.removeClass("node-active-worker worker-pulse");
            if (n.data.collapsed) ex.addClass("node-collapsed");
            else ex.removeClass("node-collapsed");
          }
        }
        for (const e of edges) {
          const ex = cy.getElementById(e.data.id);
          const shouldClean = typeof e.classes === "string" && e.classes.includes("clean-edge");
          if (ex.length === 0) {
            const added = cy.add(e);
            if (shouldClean && zoomDetailRef.current) added.addClass("zoom-detail");
            freshlyAdded.push(added);
            structuralChanged = true;
          } else {
            if (ex.source().id() !== e.data.source || ex.target().id() !== e.data.target) {
              ex.move({ source: e.data.source, target: e.data.target });
              structuralChanged = true;
            }
            ex.data(e.data);
            if (shouldClean) {
              ex.addClass("clean-edge");
              if (zoomDetailRef.current) ex.addClass("zoom-detail");
              else ex.removeClass("zoom-detail");
            } else {
              ex.removeClass("clean-edge zoom-detail");
            }
          }
        }
      });

      if (freshlyAdded.length > 0 && freshlyAdded.length <= 12) {
        for (const el of freshlyAdded) fadeInFreshElement(el);
      }

      if (structuralChanged) {
        runLayout();
      } else if (shouldFitNextLayoutRef.current && !layoutRunningRef.current) {
        shouldFitNextLayoutRef.current = false;
        applyFit();
      }
    },
    [snapshotNodePositions, initialPositionForNode, fadeInFreshElement, runLayout, applyFit],
  );

  useEffect(() => {
    if (!containerRef.current) return undefined;
    const cy = cytoscape({
      container: containerRef.current,
      elements,
      wheelSensitivity: 0.16,
      minZoom: 0.05,
      maxZoom: 3.5,
      boxSelectionEnabled: false,
      style: [
        {
          selector: 'node[nodeType="origin"]',
          style: {
            label: "data(label)",
            shape: "round-rectangle",
            "background-color": "#14b8a6",
            color: "#fff",
            "font-family": "sans-serif",
            "font-size": 11,
            "font-weight": "bold",
            "text-wrap": "wrap",
            "text-max-width": 116,
            "text-overflow-wrap": "anywhere",
            "text-valign": "center",
            "text-halign": "center",
            width: "data(width)",
            height: "data(height)",
            "border-width": 0,
          },
        },
        {
          selector: 'node[nodeType="goal"]',
          style: {
            label: "data(label)",
            shape: "round-rectangle",
            "background-color": "#f43f5e",
            color: "#fff",
            "font-family": "sans-serif",
            "font-size": 11,
            "font-weight": "bold",
            "text-wrap": "wrap",
            "text-max-width": 116,
            "text-overflow-wrap": "anywhere",
            "text-valign": "center",
            "text-halign": "center",
            width: "data(width)",
            height: "data(height)",
            "border-width": 0,
          },
        },
        {
          selector: 'node[nodeType="goal"][status="completed"]',
          style: { "background-color": "#10b981", "border-color": "#047857", "border-width": 2 },
        },
        {
          selector: 'node[nodeType="fact"]',
          style: {
            label: "data(label)",
            shape: "round-rectangle",
            "background-color": "#6366f1",
            color: "#fff",
            "font-family": "sans-serif",
            "font-size": 10,
            "font-weight": "bold",
            "text-wrap": "wrap",
            "text-max-width": 116,
            "text-overflow-wrap": "anywhere",
            "text-valign": "center",
            "text-halign": "center",
            width: "data(width)",
            height: "data(height)",
            "border-width": 0,
          },
        },
        {
          selector: 'node[nodeType="fact"][kind="inference"]',
          style: { "background-color": "#7c3aed", "border-color": "#5b21b6", "border-width": 2 },
        },
        {
          selector: 'node[nodeType="fact"][kind="negative_result"]',
          style: { "background-color": "#64748b", "border-color": "#475569", "border-width": 2 },
        },
        {
          selector: 'node[nodeType="fact"][kind="execution_error"]',
          style: { "background-color": "#dc2626", "border-color": "#991b1b", "border-width": 2 },
        },
        {
          selector: 'node[nodeType="fact"][testResult="inconclusive"]',
          style: { "border-color": "#f59e0b", "border-width": 3 },
        },
        {
          selector: 'node[nodeType="fact"][findingSeverity="low"]',
          style: {
            "border-color": "#38bdf8",
            "border-width": 2,
          },
        },
        {
          selector: 'node[nodeType="fact"][findingSeverity="medium"]',
          style: {
            "border-color": "#eab308",
            "border-width": 2.5,
            "underlay-color": "#eab308",
            "underlay-opacity": 0.16,
            "underlay-padding": 4,
          },
        },
        {
          selector: 'node[nodeType="fact"][findingSeverity="high"]',
          style: {
            "border-color": "#f97316",
            "border-width": 3,
            "underlay-color": "#f97316",
            "underlay-opacity": 0.24,
            "underlay-padding": 5,
          },
        },
        {
          selector: 'node[nodeType="fact"][findingSeverity="critical"]',
          style: {
            "border-color": "#ef4444",
            "border-width": 3.5,
            "underlay-color": "#ef4444",
            "underlay-opacity": 0.3,
            "underlay-padding": 6,
          },
        },
        {
          selector: "node.node-collapsed",
          style: {
            "border-style": "double",
            "border-width": 4,
            "border-color": "#0f172a",
          },
        },
        {
          selector: 'node[nodeType="in_progress"]',
          style: {
            label: "data(label)",
            shape: "ellipse",
            "background-color": "#f59e0b",
            "background-opacity": 0.9,
            color: "#fff",
            "font-family": "sans-serif",
            "font-size": 9,
            "font-weight": "bold",
            "text-valign": "center",
            "text-halign": "center",
            width: 24,
            height: 24,
            "border-width": 2,
            "border-color": "#d97706",
          },
        },
        {
          selector: "node.node-active-worker",
          style: {
            "border-color": "#3b82f6",
            "border-width": 2,
            "underlay-color": "#3b82f6",
            "underlay-opacity": 0.34,
            "underlay-padding": 3,
            "transition-property": "underlay-padding, underlay-opacity",
            "transition-duration": "1s",
            "transition-timing-function": "ease-in-out",
          },
        },
        {
          selector: "node.node-active-worker.worker-pulse",
          style: {
            "underlay-opacity": 0,
            "underlay-padding": 11,
          },
        },
        {
          selector: 'node[nodeType="unclaimed"]',
          style: {
            label: "data(label)",
            shape: "ellipse",
            "background-color": "#cbd5e1",
            "background-opacity": 0.55,
            color: "#64748b",
            "font-family": "sans-serif",
            "font-size": 9,
            "font-weight": "bold",
            "text-valign": "center",
            "text-halign": "center",
            width: 22,
            height: 22,
            "border-width": 1.5,
            "border-color": "#94a3b8",
            "border-style": "dashed",
          },
        },
        {
          selector: 'node[nodeType="step_pending"]',
          style: {
            "background-color": "#1c212b",
            "background-opacity": 0.96,
            label: "data(label)",
            "border-color": "#f59e0b",
            color: "#fdba74",
            shape: "round-rectangle",
            "font-family": "sans-serif",
            "font-size": 10,
            "font-weight": "bold",
            width: "data(width)",
            height: "data(height)",
            "border-width": 1.5,
            "border-style": "dashed",
            "text-wrap": "wrap",
            "text-max-width": 70,
            "text-valign": "center",
            "text-halign": "center",
          },
        },
        {
          selector: 'node[nodeType="step_running"]',
          style: {
            "background-color": "#fb923c",
            "background-opacity": 0.96,
            label: "data(label)",
            "border-color": "#ea580c",
            color: "#fff7ed",
            shape: "round-rectangle",
            "font-family": "sans-serif",
            "font-size": 10,
            "font-weight": "bold",
            width: "data(width)",
            height: "data(height)",
            "border-width": 2,
            "text-wrap": "wrap",
            "text-max-width": 70,
            "text-valign": "center",
            "text-halign": "center",
          },
        },
        {
          selector: 'node[nodeType="step_done"]',
          style: {
            label: "data(label)", shape: "round-rectangle",
            "background-color": "#059669", color: "#ecfdf5",
            "font-family": "sans-serif", "font-size": 10, "font-weight": "bold",
            width: "data(width)", height: "data(height)", "border-width": 0,
            "text-wrap": "wrap", "text-max-width": 104,
            "text-valign": "center", "text-halign": "center",
          },
        },
        {
          selector: 'node[nodeType="step_failed"]',
          style: {
            label: "!", shape: "ellipse",
            "background-color": "#dc2626", color: "#fef2f2",
            "font-family": "sans-serif", "font-size": 12, "font-weight": "bold",
            width: 24, height: 24,
            "border-width": 2, "border-color": "#991b1b",
            "text-valign": "center", "text-halign": "center",
          },
        },
        {
          selector: 'node[nodeType="step_abandoned"]',
          style: {
            label: "×", shape: "ellipse",
            "background-color": "#64748b", "background-opacity": 0.5, color: "#e2e8f0",
            "font-family": "sans-serif", "font-size": 12, "font-weight": "bold",
            width: 22, height: 22,
            "border-width": 1.5, "border-style": "dashed", "border-color": "#94a3b8", "border-opacity": 0.65,
            "text-valign": "center", "text-halign": "center",
          },
        },
        {
          selector: 'node[nodeType="finding"]',
          style: {
            label: "data(label)", shape: "diamond",
            "background-color": "#8b5cf6", color: "#ffffff",
            "font-family": "sans-serif", "font-size": 10, "font-weight": "bold",
            width: "data(width)", height: "data(height)", "border-width": 0,
            "text-wrap": "wrap", "text-max-width": 104,
            "text-valign": "center", "text-halign": "center",
          },
        },
        {
          selector: 'edge[status="step_source"], edge[status="step_result"], edge[status="step_scope"], edge[status="goal_child"], edge[status="goal_evidence"], edge[status="finding"]',
          style: {
            width: 1.8, "line-color": "#94a3b8", "target-arrow-color": "#94a3b8",
            "target-arrow-shape": "triangle", "curve-style": "bezier", "arrow-scale": 0.8,
          },
        },
        {
          selector: 'edge[status="step_scope"], edge[status="goal_evidence"]',
          style: { "line-style": "dashed", "line-color": "#94a3b8", "target-arrow-color": "#94a3b8", label: "data(label)", "font-size": 7, color: "#94a3b8", "text-rotation": "autorotate", "text-wrap": "ellipsis", "text-max-width": 80, "text-margin-y": -8 },
        },
        {
          selector: 'edge[status="finding"]',
          style: { "line-color": "#a78bfa", "target-arrow-color": "#a78bfa" },
        },
        {
          selector: 'edge[status="concluded"]',
          style: {
            width: 2,
            "line-color": "#6ee7b7",
            "target-arrow-color": "#6ee7b7",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#64748b",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 80,
            "text-wrap": "ellipsis",
            "text-background-color": "#f8fafc",
            "text-background-opacity": 0.85,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.9,
          },
        },
        {
          selector: 'edge[status="in_progress"]',
          style: {
            width: 2,
            "line-color": "#fbbf24",
            "line-style": "dashed",
            "line-dash-pattern": [8, 4],
            "line-dash-offset": 0,
            "target-arrow-color": "#fbbf24",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            "arrow-scale": 0.9,
            label: "data(label)",
            "font-size": 7,
            color: "#b45309",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 80,
            "text-wrap": "ellipsis",
            "text-background-color": "#fffbeb",
            "text-background-opacity": 0.85,
            "text-background-padding": 2,
            "text-events": "yes",
          },
        },
        {
          selector: 'edge[status="unclaimed"]',
          style: {
            width: 1.5,
            "line-color": "#cbd5e1",
            "line-style": "dashed",
            "line-dash-pattern": [5, 5],
            "target-arrow-color": "#cbd5e1",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#94a3b8",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 80,
            "text-wrap": "ellipsis",
            "text-background-color": "#f8fafc",
            "text-background-opacity": 0.85,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.7,
          },
        },
        {
          selector: 'edge[status="failed"]',
          style: {
            width: 1.5,
            "line-color": "#f87171",
            "line-style": "dashed",
            "line-dash-pattern": [5, 4],
            "target-arrow-color": "#f87171",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#b91c1c",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 80,
            "text-wrap": "ellipsis",
            "text-background-color": "#fef2f2",
            "text-background-opacity": 0.85,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.7,
          },
        },
        {
          selector: 'edge[status="abandoned"]',
          style: {
            width: 1.2,
            "line-color": "#cbd5e1",
            "line-opacity": 0.55,
            "line-style": "dotted",
            "target-arrow-color": "#cbd5e1",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#94a3b8",
            "text-opacity": 0.65,
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 80,
            "text-wrap": "ellipsis",
            "text-background-color": "#f8fafc",
            "text-background-opacity": 0.7,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.6,
          },
        },
        {
          selector: 'edge[status="step_pending"]',
          style: {
            width: 2,
            "line-color": "#fdba74",
            "line-style": "dashed",
            "line-dash-pattern": [8, 4],
            "line-dash-offset": 0,
            "target-arrow-color": "#fdba74",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#c2410c",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 88,
            "text-wrap": "ellipsis",
            "text-background-color": "#fff7ed",
            "text-background-opacity": 0.92,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.85,
          },
        },
        {
          selector: 'edge[status="step_running"]',
          style: {
            width: 2.5,
            "line-color": "#fb923c",
            "line-style": "dashed",
            "line-dash-pattern": [10, 4],
            "line-dash-offset": 0,
            "target-arrow-color": "#fb923c",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 7,
            color: "#c2410c",
            "text-rotation": "autorotate",
            "text-margin-y": -9,
            "text-max-width": 88,
            "text-wrap": "ellipsis",
            "text-background-color": "#fff7ed",
            "text-background-opacity": 0.92,
            "text-background-padding": 2,
            "text-events": "yes",
            "arrow-scale": 0.95,
          },
        },
        {
          selector: 'edge[edgeType="step_scope"]',
          style: {
            label: "",
            width: 1.8,
            "curve-style": "bezier",
            "line-style": "dotted",
            "line-dash-pattern": [2, 5],
            "target-arrow-shape": "triangle-backcurve",
            "arrow-scale": 0.75,
            "target-distance-from-node": 2,
          },
        },
        {
          selector: "edge.clean-edge",
          style: {
            "text-opacity": 0,
            "text-background-opacity": 0,
            "text-events": "no",
          },
        },
        {
          selector: "edge.clean-edge.zoom-detail, edge.clean-edge.hover-edge, edge.clean-edge.highlight, edge.clean-edge.focus, edge.clean-edge.search-match, edge.clean-edge.search-current",
          style: {
            "text-opacity": 1,
            "text-background-opacity": 0.92,
            "text-events": "yes",
          },
        },
        {
          selector: "edge.secondary-ref-edge",
          style: {
            width: 1.6,
            "line-color": "#8b5cf6",
            "line-style": "dashed",
            "line-dash-pattern": [4, 4],
            "target-arrow-color": "#8b5cf6",
            "target-arrow-shape": "triangle",
            "curve-style": "unbundled-bezier",
            "control-point-distances": [-34],
            "control-point-weights": [0.5],
            "arrow-scale": 0.75,
            label: "",
            opacity: 0.85,
            "z-index": 996,
          },
        },
        { selector: ".faded", style: { opacity: 0.16 } },
        { selector: ".search-dim", style: { opacity: 0.22 } },
        { selector: ".highlight", style: { opacity: 1, "z-index": 999 } },
        { selector: "edge.highlight", style: { opacity: 1, "z-index": 999 } },
        {
          selector: "node.focus",
          style: {
            opacity: 1,
            "border-width": 3,
            "border-color": "#312e81",
            "border-opacity": 0.95,
            "z-index": 1000,
          },
        },
        {
          selector: "edge.focus",
          style: {
            opacity: 1,
            "z-index": 1000,
            "overlay-color": "#93c5fd",
            "overlay-opacity": 0.22,
            "overlay-padding": 5,
          },
        },
        {
          selector: "node.selected-fact",
          style: {
            opacity: 1,
            "underlay-color": "#93c5fd",
            "underlay-padding": 8,
            "underlay-opacity": 0.34,
            "z-index": 1001,
          },
        },
        {
          selector: "node.search-match",
          style: {
            opacity: 1,
            "border-width": 3,
            "border-color": "#06b6d4",
            "underlay-color": "#06b6d4",
            "underlay-opacity": 0.28,
            "underlay-padding": 5,
            "z-index": 997,
          },
        },
        {
          selector: "edge.search-match",
          style: {
            opacity: 1,
            "line-color": "#06b6d4",
            "target-arrow-color": "#06b6d4",
            width: 2.8,
            "z-index": 997,
          },
        },
        {
          selector: "node.search-current",
          style: {
            opacity: 1,
            "border-width": 3.5,
            "border-color": "#f59e0b",
            "underlay-color": "#f59e0b",
            "underlay-opacity": 0.42,
            "underlay-padding": 7,
            "z-index": 1002,
          },
        },
        {
          selector: "edge.search-current",
          style: {
            opacity: 1,
            "line-color": "#f59e0b",
            "target-arrow-color": "#f59e0b",
            width: 3.2,
            "z-index": 1002,
          },
        },
        { selector: "node, edge", style: { "font-family": "sans-serif", "text-overflow-wrap": "anywhere" } },
      ],
    });
    cyRef.current = cy;
    shouldFitNextLayoutRef.current = true;
    const workerPulseTimer = window.setInterval(() => {
      cy.nodes(".node-active-worker").toggleClass("worker-pulse");
    }, 1000);
    const onFitEvent = () => applyFit();
    const onZoom = () => {
      if (!programmaticViewportRef.current) userMovedViewportRef.current = true;
      const detailed = cy.zoom() >= EDGE_LABEL_ZOOM_THRESHOLD;
      if (detailed !== zoomDetailRef.current) {
        zoomDetailRef.current = detailed;
        if (detailed) cy.edges(".clean-edge").addClass("zoom-detail");
        else cy.edges(".clean-edge").removeClass("zoom-detail");
      }
    };
    const onPan = () => {
      if (!programmaticViewportRef.current) userMovedViewportRef.current = true;
    };
    cy.on("zoom", onZoom);
    cy.on("pan", onPan);
    cy.on("mouseover", "edge", (event) => {
      event.target.addClass("hover-edge");
    });
    cy.on("mouseout", "edge", (event) => {
      event.target.removeClass("hover-edge");
    });
    window.addEventListener("rabbit:fit-graph", onFitEvent);
    cy.on("tap", "node", (event) => {
      const node = event.target;
      const nodeType = String(node.data("nodeType") || "fact");
      const type = node.data("stepId") ? "step" : nodeType === "origin" ? "fact" : nodeType;
      lastCanvasTapKeyRef.current = `${type}:${node.id()}`;
      onSelect({ type, id: node.id() });
    });
    cy.on("dbltap", "node", (event) => {
      const node = event.target;
      const view = resolvedViewRef.current;
      if (!view || view.mode === "classic" || !onToggleCollapseRef.current) return;
      if (view.collapsibleIds.has(node.id()) || node.data("collapsed")) {
        onToggleCollapseRef.current(node.id());
      }
    });
    cy.on("tap", "edge", (event) => {
      const edge = event.target;
      const status = edge.data("status");
      let next = null;
      if (edge.data("stepId")) next = { type: "step", id: edge.data("stepId") };
      else if (status === "step_source") next = { type: "step", id: edge.target().id() };
      else if (status === "step_result" || status === "step_scope") next = { type: "step", id: edge.source().id() };
      else if (status === "finding") next = { type: "finding", id: edge.target().id() };
      else if (status === "goal_child" || status === "goal_evidence") next = { type: "goal", id: edge.target().id() };
      if (next) {
        lastCanvasTapKeyRef.current = `${next.type}:${next.id}`;
        onSelect(next);
      }
    });
    cy.on("tap", (event) => {
      if (event.target === cy) {
        lastCanvasTapKeyRef.current = null;
        onSelect(null);
      }
    });
    const resizeObserver =
      typeof ResizeObserver === "undefined"
        ? null
        : new ResizeObserver(() => {
            cy.resize();
            if (
              cy.elements().length > 0
              && !userMovedViewportRef.current
              && !layoutRunningRef.current
              && !pendingFocusRef.current
              && !programmaticViewportRef.current
            ) {
              applyFit();
            }
          });
    resizeObserver?.observe(containerRef.current);
    return () => {
      layoutGenRef.current += 1;
      viewportAnimGenRef.current += 1;
      if (activeLayoutRef.current) {
        try {
          activeLayoutRef.current.stop();
        } catch {
          // Ignore stop errors during teardown.
        }
        activeLayoutRef.current = null;
      }
      layoutRunningRef.current = false;
      pendingFocusRef.current = null;
      programmaticViewportRef.current = false;
      resizeObserver?.disconnect();
      window.removeEventListener("rabbit:fit-graph", onFitEvent);
      window.clearInterval(workerPulseTimer);
      cy.destroy();
      cyRef.current = null;
    };
  }, [onSelect, applyFit]);

  // Data update: diff the desired elements into the live cy instance.
  // Preserves user zoom/pan during background polls and only fits on mode/project switch.
  useEffect(() => {
    if (prevModeRef.current !== viewMode || prevProjectIdRef.current !== projectId) {
      prevModeRef.current = viewMode;
      prevProjectIdRef.current = projectId;
      shouldFitNextLayoutRef.current = true;
      userMovedViewportRef.current = false;
    }
    if (!cyRef.current) return;
    updateGraph(elements);
  }, [elements, updateGraph, viewMode, projectId]);

  // Full re-layout only when the user switches layout engine.
  useEffect(() => {
    if (!cyRef.current) return;
    shouldFitNextLayoutRef.current = true;
    runLayout();
  }, [runLayout]);

  // Selection spotlight + on-demand secondary parent reference edges + Inspector pan.
  useEffect(() => {
    const cy = cyRef.current;
    if (!cy) return;
    cy.batch(() => {
      cy.edges(".secondary-ref-edge").remove();
      cy.elements().removeClass("highlight focus faded selected-fact");
    });
    if (!selected?.id) {
      lastPannedSelectionKeyRef.current = null;
      lastCanvasTapKeyRef.current = null;
      return;
    }

    const selectionKey = `${selected.type}:${selected.id}`;
    const isCleanTree = resolvedView.mode !== "classic";
    let resolvePanTarget = null;

    const addSecondaryRefs = (refs) => {
      let added = cy.collection();
      if (!isCleanTree || !refs?.length) return added;
      for (const ref of refs) {
        const srcEl = cy.getElementById(ref.source);
        const tgtEl = cy.getElementById(ref.target);
        if (!srcEl.length || !tgtEl.length) continue;
        const refId = `ref:${ref.stepId}:${ref.source}:${ref.target}`;
        if (cy.getElementById(refId).length) continue;
        const created = cy.add({
          group: "edges",
          classes: "secondary-ref-edge highlight",
          data: {
            id: refId,
            source: ref.source,
            target: ref.target,
            stepId: ref.stepId,
            label: ref.label,
            status: ref.status,
          },
        });
        added = added.add(created).add(srcEl);
      }
      return added;
    };

    if (selected.type === "step") {
      const stepEdges = cy.edges().filter((edge) => !edge.hasClass("secondary-ref-edge") && edge.data("stepId") === selected.id);
      const stepNode = cy.getElementById(selected.id);
      if (!stepEdges.length && !stepNode.length) {
        lastPannedSelectionKeyRef.current = null;
        return;
      }
      let visible = stepEdges.add(stepNode).add(stepEdges.connectedNodes());
      if (isCleanTree) {
        visible = visible
          .add(stepEdges.sources().predecessors())
          .add(stepNode.predecessors())
          .add(stepEdges.targets().successors())
          .add(addSecondaryRefs(resolvedView.secondaryParentsByStep.get(selected.id)));
      }
      cy.batch(() => {
        stepEdges.addClass("focus");
        stepNode.addClass("focus");
        visible.not(stepEdges).not(stepNode).addClass("highlight");
        cy.elements().not(visible).addClass("faded");
      });
      const stepId = selected.id;
      resolvePanTarget = (liveCy) => {
        const node = liveCy.getElementById(stepId);
        if (node.length) return node;
        return liveCy.edges()
          .filter((edge) => !edge.hasClass("secondary-ref-edge") && edge.data("stepId") === stepId)
          .targets()
          .first();
      };
    } else {
      let focusId = selected.id;
      if (selected.type === "finding") {
        const finding = (detail?.findings || []).find((item) => item.id === selected.id);
        focusId = finding?.fact_id || null;
      }
      if (!focusId) {
        lastPannedSelectionKeyRef.current = null;
        return;
      }
      const focusNode = cy.getElementById(focusId);
      if (!focusNode.length) {
        lastPannedSelectionKeyRef.current = null;
        return;
      }
      let visible;
      if (isCleanTree) {
        visible = focusNode
          .add(focusNode.predecessors())
          .add(focusNode.successors())
          .add(addSecondaryRefs(resolvedView.secondaryParentsByTarget.get(focusId)));
      } else {
        const connectedEdges = focusNode.connectedEdges();
        visible = focusNode.add(connectedEdges).add(connectedEdges.connectedNodes());
      }
      cy.batch(() => {
        focusNode.addClass("focus selected-fact");
        visible.not(focusNode).addClass("highlight");
        cy.elements().not(visible).addClass("faded");
      });
      resolvePanTarget = (liveCy) => liveCy.getElementById(focusId);
    }

    if (resolvePanTarget) {
      const cameFromCanvas = lastCanvasTapKeyRef.current === selectionKey;
      lastCanvasTapKeyRef.current = null;
      if (!cameFromCanvas && lastPannedSelectionKeyRef.current !== selectionKey) {
        lastPannedSelectionKeyRef.current = selectionKey;
        animateFocusTarget(cy, resolvePanTarget, 0.85);
      } else {
        lastPannedSelectionKeyRef.current = selectionKey;
      }
    }
  }, [detail, selected, resolvedView, animateFocusTarget]);

  // Search match highlighting and smooth jump to active match.
  useEffect(() => {
    const cy = cyRef.current;
    if (!cy) return;
    cy.batch(() => {
      cy.elements().removeClass("search-match search-current search-dim");
    });
    const trimmed = String(searchQuery || "").trim();
    if (!trimmed) {
      lastPannedSearchKeyRef.current = null;
      return;
    }

    let matched = cy.collection();
    for (const match of searchMatches || []) {
      if (match.type === "step" && !match.isOpen) {
        const edges = cy.edges().filter((edge) => !edge.hasClass("secondary-ref-edge") && edge.data("stepId") === match.id);
        matched = matched.add(edges);
        const tgt = cy.getElementById(match.targetNodeId);
        if (tgt.length) matched = matched.add(tgt);
      } else {
        const el = cy.getElementById(match.id);
        if (el.length) matched = matched.add(el);
      }
    }

    let currentEl = cy.collection();
    let panEl = null;
    if (activeSearchMatch) {
      if (activeSearchMatch.type === "step" && !activeSearchMatch.isOpen) {
        const edges = cy.edges().filter((edge) => !edge.hasClass("secondary-ref-edge") && edge.data("stepId") === activeSearchMatch.id);
        const tgt = cy.getElementById(activeSearchMatch.targetNodeId);
        currentEl = edges.add(tgt);
        panEl = tgt.length ? tgt : edges;
      } else {
        currentEl = cy.getElementById(activeSearchMatch.id);
        panEl = currentEl;
      }
    }

    cy.batch(() => {
      if (matched.length > 0) {
        cy.elements().not(matched).addClass("search-dim");
        matched.addClass("search-match");
      }
      if (currentEl.length > 0) {
        currentEl.addClass("search-current");
      }
    });

    if (panEl && panEl.length && activeSearchMatch) {
      const searchKey = `${activeSearchMatch.type}:${activeSearchMatch.id}`;
      if (lastPannedSearchKeyRef.current !== searchKey) {
        lastPannedSearchKeyRef.current = searchKey;
        const matchSnapshot = activeSearchMatch;
        animateFocusTarget(
          cy,
          (liveCy) => {
            if (matchSnapshot.type === "step" && !matchSnapshot.isOpen) {
              const tgt = liveCy.getElementById(matchSnapshot.targetNodeId);
              if (tgt.length) return tgt;
              return liveCy.edges().filter(
                (edge) => !edge.hasClass("secondary-ref-edge") && edge.data("stepId") === matchSnapshot.id,
              );
            }
            return liveCy.getElementById(matchSnapshot.id);
          },
          0.9,
        );
      }
    } else {
      lastPannedSearchKeyRef.current = null;
    }
  }, [searchQuery, searchMatches, activeSearchMatch, resolvedView, animateFocusTarget]);

  return <div className="graph-canvas" ref={containerRef} />;
}

function InspectorListItem({ title, description, meta, onClick }) {
  const Comp = onClick ? "button" : "article";
  const props = onClick
    ? {
        type: "button",
        onClick,
      }
    : {};
  return (
    <Comp className={cn("timeline-item", onClick && "clickable")} {...props}>
      <div className="timeline-item-head">
        <strong className="timeline-item-title" title={title}>
          {title}
        </strong>
      </div>
      <p title={description}>{description}</p>
      <small title={meta}>{meta}</small>
    </Comp>
  );
}

function traceValueText(value) {
  if (value === null || value === undefined) return "—";
  if (typeof value === "string") return value;
  return JSON.stringify(value, null, 2);
}

function ExecutionTraceHistory({ projectId, traces, loadError = null, title, onViewSession = null }) {
  const { t, formatDateTime } = useI18n();
  const [openExecutionId, setOpenExecutionId] = useState(null);
  const [documents, setDocuments] = useState({});
  const [errors, setErrors] = useState({});
  const [loadingId, setLoadingId] = useState(null);

  const toggleTrace = async (executionId) => {
    if (openExecutionId === executionId) {
      setOpenExecutionId(null);
      return;
    }
    setOpenExecutionId(executionId);
    if (documents[executionId] || loadingId === executionId) return;
    setLoadingId(executionId);
    try {
      const document = await requestProjectRead(`/projects/${projectId}/executions/${executionId}/trace`);
      setDocuments((current) => ({ ...current, [executionId]: document }));
      setErrors((current) => ({ ...current, [executionId]: null }));
    } catch (error) {
      setErrors((current) => ({
        ...current,
        [executionId]: traceLoadErrorDescriptor(error, "trace.documentLoadFailed"),
      }));
    } finally {
      setLoadingId((current) => (current === executionId ? null : current));
    }
  };

  return (
    <section className="execution-trace-history">
      <div className="execution-trace-heading">
        <div>
          <span>{t("trace.diagnostics")}</span>
          <h4>{title ?? t("trace.title")}</h4>
        </div>
        <Badge tone="muted">{traces.length}</Badge>
      </div>
      <p className="execution-trace-warning">{t("trace.warning")}</p>
      {loadError && (
        <p className="execution-trace-error">{t("trace.listError")}: {resolveLocalizedMessage(loadError, t)}</p>
      )}
      {!loadError && traces.length === 0 ? (
        <p className="execution-trace-empty">{t("trace.empty")}</p>
      ) : traces.length > 0 ? (
        <div className="execution-trace-list">
          {traces.map((trace) => {
            const isOpen = openExecutionId === trace.execution_id;
            const document = documents[trace.execution_id];
            return (
              <article className="execution-trace-item" key={trace.execution_id}>
                <div className="execution-trace-row">
                  <button
                    className="execution-trace-toggle"
                    type="button"
                    onClick={() => toggleTrace(trace.execution_id)}
                    aria-expanded={isOpen}
                  >
                    <div>
                      <strong>
                        {traceKindLabel(t, trace.execution_kind)}
                        {trace.step_id ? ` · ${trace.step_id}` : ""}
                      </strong>
                      <code>{trace.execution_id}</code>
                    </div>
                    <div className="execution-trace-summary-meta">
                      <span>{traceStatusLabel(t, trace.status)}</span>
                      <span>{trace.worker}</span>
                      <span>{formatDateTime(trace.trace_created_at)}</span>
                    </div>
                  </button>
                  {onViewSession && (
                    <button
                      className="ghost-button compact execution-trace-session-btn"
                      type="button"
                      onClick={() => onViewSession(trace)}
                    >
                      <Terminal size={13} />
                      {t("trace.viewSession")}
                    </button>
                  )}
                </div>
                {isOpen && (
                  <div className="execution-trace-document">
                    {loadingId === trace.execution_id && (
                      <p role="status"><Loader2 className="spin" size={16} /> {t("trace.loading")}</p>
                    )}
                    {errors[trace.execution_id] && (
                      <p className="execution-trace-error">{resolveLocalizedMessage(errors[trace.execution_id], t)}</p>
                    )}
                    {document && (
                      <>
                        <div className="execution-trace-flags">
                          <Badge tone={document.complete ? "success" : "warning"}>
                            {document.complete ? t("trace.complete") : t("trace.partial")}
                          </Badge>
                          <span>{t("trace.toolCount")}: {document.summary.tool_count ?? t("common.notCollected")}</span>
                          <span>{t("trace.parseErrorCount")}: {document.summary.parse_errors ?? t("common.notCollected")}</span>
                          <span>{t("trace.redaction")}: {document.redaction}</span>
                        </div>
                        {document.phases.map((phase, phaseIndex) => (
                          <section
                            className="execution-trace-phase"
                            key={`${trace.execution_id}-${phase.phase}-${phaseIndex}`}
                          >
                            <header>
                              <strong>{tracePhaseLabel(t, phase.phase)}</strong>
                              <span>{t("trace.exitCode")}: {phase.returncode ?? "—"}</span>
                              {phase.timed_out && <Badge tone="warning">{t("trace.timedOut")}</Badge>}
                              {phase.cancelled && <Badge tone="warning">{t("trace.cancelled")}</Badge>}
                            </header>
                            {phase.cancel_reason && <p>{t("trace.cancelReason")}: {phase.cancel_reason}</p>}
                            {phase.tools.length === 0 ? (
                              <p className="execution-trace-empty">{t("trace.noTools")}</p>
                            ) : (
                              <div className="execution-tool-list">
                                {phase.tools.map((tool, toolIndex) => (
                                  <article
                                    className="execution-tool-item"
                                    key={`${tool.call_id}-${toolIndex}`}
                                  >
                                    <header>
                                      <strong>{tool.name}</strong>
                                      <code>{tool.call_id}</code>
                                      <Badge tone={tool.is_error ? "danger" : tool.status === "completed" ? "success" : "warning"}>
                                        {traceToolStatusLabel(t, tool.status, tool.is_error)}
                                      </Badge>
                                      {tool.duration_ms !== null && <span>{tool.duration_ms}ms</span>}
                                    </header>
                                    <details>
                                      <summary>{t("trace.arguments")}</summary>
                                      <pre>{traceValueText(tool.arguments)}</pre>
                                    </details>
                                    <details>
                                      <summary>{t("trace.result")}</summary>
                                      <pre>{traceValueText(tool.result)}</pre>
                                    </details>
                                  </article>
                                ))}
                              </div>
                            )}
                          </section>
                        ))}
                      </>
                    )}
                  </div>
                )}
              </article>
            );
          })}
        </div>
      ) : null}
    </section>
  );
}

function Inspector({ detail, campaign, selected, setSelected, tab, setTab, timeline, onRetryOverview, executionTraces, executionTraceError, onRefresh, onViewWorkerSession, runAction }) {
  const { t, formatDateTime } = useI18n();
  const facts = detail.facts;
  const steps = detail.steps;
  const fact = selected?.type === "fact" ? facts.find((item) => item.id === selected.id) : null;
  const step = selected?.type === "step" ? steps.find((item) => item.id === selected.id) : null;
  const goal = selected?.type === "goal" ? (detail.goals || []).find((item) => item.id === selected.id) : null;
  const finding = selected?.type === "finding" ? (detail.findings || []).find((item) => item.id === selected.id) : null;
  const factTraces = fact?.producer_execution_id
    ? executionTraces.filter((trace) => trace.execution_id === fact.producer_execution_id)
    : [];
  const stepTraces = step
    ? executionTraces.filter((trace) => trace.step_id === step.id)
    : [];
  const activeStepTrace = stepTraces.find(
    (trace) => trace.status === "claimed" || trace.status === "running",
  ) || null;
  const latestStepTrace = stepTraces[0] || null;
  const openTraceSession = (trace) => {
    onViewWorkerSession({
      projectId: detail.project.id,
      executionId: trace.execution_id,
      executionKind: trace.execution_kind,
      worker: trace.worker,
      stepId: trace.step_id || null,
      status: trace.status || null,
    });
  };
  const selectedFactKind = fact ? factKindMeta(t, fact.kind) : null;
  const selectedTestResult = fact?.test_result ? testResultMeta(t, fact.test_result) : null;
  const tabs = [
    ["details", t("inspector.details"), null],
    ["hints", t("inspector.hints"), detail.hints.length],
    ["logs", t("trace.title"), executionTraces.length],
    ["timeline", t("workspace.timeline"), timeline?.events?.length ?? null],
  ];

  const reviveStep = async () => {
    if (!step) return;
    await runAction({ messageKey: "inspector.stepRevived" }, () =>
      apiRequest(`/projects/${detail.project.id}/steps/${step.id}`, {
        method: "PATCH",
        body: { failure_count: 0 },
      }),
    );
    onRefresh();
  };

  const stepRetryCapped = Boolean(
    step && !step.to && !step.abandoned && !step.worker && (step.failure_count || 0) >= 3,
  );
  const stepStatus = step
    ? step.to
      ? "concluded"
      : (step.outcome === "failed" || stepRetryCapped)
        ? "failed"
        : step.abandoned
          ? "abandoned"
          : step.worker
            ? "in_progress"
            : "unclaimed"
    : null;
  const stepStatusTone = stepStatus === "concluded"
    ? "success"
    : stepStatus === "failed"
      ? "danger"
      : stepStatus === "in_progress"
        ? "warning"
        : "muted";

  return (
    <aside className="inspector" aria-label={t("inspector.title")}>
      <div className="inspector-tabs" role="group" aria-label={t("inspector.sections")}>
        {tabs.map(([key, label, count]) => (
          <button key={key} className={cn(tab === key && "active")} type="button" aria-pressed={tab === key} onClick={() => setTab(key)}>
            <span className="inspector-tab-label">{label}</span>
            {count !== null && <span className="inspector-tab-badge">{count}</span>}
          </button>
        ))}
      </div>
      <div className="inspector-body">
        {tab === "details" && (
          <>
            {!selected && (
              <>
                <div className="detail-card">
                  <span>{t("inspector.project")}</span>
                  <h3>{detail.project.title}</h3>
                  <p>{detail.project.id}</p>
                  <div className="detail-grid">
                    <MiniStat label={t("inspector.fact")} value={facts.length} />
                    <MiniStat label={t("graph.goal")} value={(detail.goals || []).length} />
                    <MiniStat label={t("inspector.step")} value={steps.length} />
                    <MiniStat label={t("inspector.finding")} value={(detail.findings || []).length} />
                  </div>
                </div>
                <ProjectReviewScope
                  detail={detail}
                  onSelect={(next) => {
                    setSelected(next);
                    setTab("details");
                  }}
                />
                <ProjectCampaignPanel campaign={campaign} />
                <ExecutionTraceHistory
                  projectId={detail.project.id}
                  traces={executionTraces}
                  loadError={executionTraceError}
                  title={t("trace.savedHistory")}
                  onViewSession={openTraceSession}
                />
              </>
            )}
            {fact && (
              <div className="detail-card">
                <span>{t("inspector.fact")}</span>
                <div className="fact-heading">
                  <h3>{fact.id}</h3>
                  <div className="fact-labels">
                    <Badge tone={selectedFactKind.tone}>{selectedFactKind.label}</Badge>
                    {selectedTestResult && <Badge tone={selectedTestResult.tone}>{selectedTestResult.label}</Badge>}
                  </div>
                </div>
                <p>{fact.description}</p>
                <div className="detail-meta">
                  <span>{t("inspector.kind")}: {selectedFactKind.label}</span>
                  {selectedTestResult && <span>{t("inspector.testResult")}: {selectedTestResult.label}</span>}
                  {fact.test_result && <span>{t("inspector.testResult")}: {testResultLabel(t, fact.test_result)}</span>}
                  <div>
                    <span>{t("inspector.sourceEvidence")}:</span>
                    <FactEvidenceLinks factIds={fact.source_fact_ids} onSelect={setSelected} emptyLabel={t("inspector.none")} />
                  </div>
                </div>
                {fact.producer_execution_id && (
                  <div className="detail-meta">
                    <span>{t("inspector.producerExecutionId")}: {fact.producer_execution_id}</span>
                    <button
                      className="primary-outline compact live-session-btn"
                      type="button"
                      onClick={() => onViewWorkerSession({
                        projectId: detail.project.id,
                        executionId: fact.producer_execution_id,
                        executionKind: factTraces[0]?.execution_kind || "execute",
                        worker: factTraces[0]?.worker || null,
                        stepId: fact.producer_step_id || null,
                        status: factTraces[0]?.status || "succeeded",
                      })}
                    >
                      <Terminal size={14} />
                      {t("inspector.viewSession")}
                    </button>
                  </div>
                )}
                {fact.producer_execution_id && (
                  <ExecutionTraceHistory
                    projectId={detail.project.id}
                    traces={factTraces}
                    loadError={executionTraceError}
                    title={t("trace.factHistory")}
                    onViewSession={openTraceSession}
                  />
                )}
              </div>
            )}
            {step && (
              <div className="detail-card">
                <span>{t("inspector.step")}</span>
                {stepStatus === "in_progress" && step.worker ? (
                  <button
                    className="primary-button compact live-session-btn"
                    type="button"
                    onClick={() => onViewWorkerSession({
                      projectId: detail.project.id,
                      executionId: activeStepTrace?.execution_id || null,
                      executionKind: "execute",
                      worker: step.worker,
                      stepId: step.id,
                      status: activeStepTrace?.status || "running",
                    })}
                  >
                    <span aria-hidden="true">🔴</span>
                    {t("inspector.liveSession")}
                  </button>
                ) : latestStepTrace ? (
                  <button
                    className="primary-outline compact live-session-btn"
                    type="button"
                    onClick={() => openTraceSession(latestStepTrace)}
                  >
                    <Terminal size={14} />
                    {t("inspector.viewSession")}
                  </button>
                ) : null}
                <div className="fact-heading">
                  <h3>{step.id}</h3>
                  {stepStatus && <Badge tone={stepStatusTone}>{stepStatusLabel(t, stepStatus)}</Badge>}
                </div>
                <p>{step.description}</p>
                <div className="detail-meta">
                  <span>{t("inspector.status")}: {stepStatusLabel(t, stepStatus)}</span>
                  <span>{t("intent.inputFacts")}: {(step.from || []).join(", ")}</span>
                  <span>{t("inspector.outputFact")}: {step.to || (step.abandoned || stepStatus === "failed" ? t("inspector.none") : t("inspector.noOutputFact"))}</span>
                  <span>{t("inspector.creator")}: {step.creator}</span>
                  <span>{t("inspector.worker")}: {step.worker || stepStatusLabel(t, "unclaimed")}</span>
                  {(step.failure_count || 0) > 0 && (
                    <span>{t("inspector.failureCount")}: {step.failure_count}</span>
                  )}
                  {step.failure_reason && (
                    <span>{t("inspector.failureReason")}: {step.failure_reason}</span>
                  )}
                </div>
                {stepRetryCapped && (
                  <div className="button-row">
                    <button className="primary-outline compact" type="button" onClick={reviveStep}>
                      <Activity size={16} />
                      {t("inspector.reviveStep")}
                    </button>
                  </div>
                )}
                <ExecutionTraceHistory
                  projectId={detail.project.id}
                  traces={stepTraces}
                  loadError={executionTraceError}
                  title={t("trace.stepHistory")}
                  onViewSession={openTraceSession}
                />
              </div>
            )}
            {goal && (
              <div className="detail-card">
                <span>{t("graph.goal")}</span>
                <h3>{goal.id}</h3>
                <p>{goal.description}</p>
                <div className="detail-meta">
                  <span>{t("inspector.status")}: {goalStatusLabel(t, goal.status)}</span>
                  <span>{t("inspector.parentGoal")}: {goal.parent_goal_id || t("inspector.rootGoal")}</span>
                  <div>
                    <span>{t("graph.completionEvidence")}:</span>
                    <FactEvidenceLinks factIds={goal.from} onSelect={setSelected} emptyLabel={t("inspector.none")} />
                  </div>
                </div>
              </div>
            )}
            {finding && (
              <div className="detail-card">
                <span>{t("inspector.finding")}</span>
                <h3>{finding.title || finding.id}</h3>
                <p>{finding.description}</p>
                <div className="detail-meta">
                  <span>ID: {finding.id}</span>
                  <span>{t("inspector.kind")}: {finding.kind}</span>
                  <span>{t("inspector.severity")}: {finding.severity === "info" ? t("inspector.severityInfo") : localizedSeverityLabel(t, finding.severity)}</span>
                  <div>
                    <span>{t("inspector.linkedFact")}:</span>
                    {finding.fact_id ? (
                      <button className="evidence-link" type="button" onClick={() => setSelected({ type: "fact", id: finding.fact_id })}>
                        {finding.fact_id}
                      </button>
                    ) : t("inspector.none")}
                  </div>
                </div>
              </div>
            )}
          </>
        )}
        {tab === "hints" && (
          <div className="timeline-list">
            {detail.hints.length === 0 ? (
              <EmptyState title={t("inspector.noHints")} />
            ) : (
              detail.hints.map((hint) => (
                <InspectorListItem
                  key={hint.id}
                  title={hint.id}
                  description={hint.content}
                  meta={`${hint.creator} · ${formatDateTime(hint.created_at)}`}
                />
              ))
            )}
          </div>
        )}
        {tab === "logs" && (
          <div className="timeline-list">
            <ExecutionTraceHistory
              projectId={detail.project.id}
              traces={executionTraces}
              loadError={executionTraceError}
              title={t("trace.toolHistory")}
              onViewSession={openTraceSession}
            />
            {steps.map((item) => (
              <InspectorListItem
                key={item.id}
                title={item.id}
                description={item.description}
                meta={item.worker || item.creator}
                onClick={() => {
                  setSelected({ type: "step", id: item.id });
                  setTab("details");
                }}
              />
            ))}
          </div>
        )}
        {tab === "timeline" && (
          <div className="timeline-list">
            {timeline === null ? (
              <EmptyState icon={Loader2} title={t("common.loading")} />
            ) : timeline.error ? (
              <EmptyState
                icon={AlertTriangle}
                title={resolveLocalizedMessage(timeline.error, t)}
                action={
                  <button className="primary-outline compact" type="button" onClick={onRetryOverview}>
                    {t("common.refresh")}
                  </button>
                }
              />
            ) : timeline.events.length === 0 ? (
              <EmptyState title={t("inspector.noTimeline")} />
            ) : (
              timeline.events.map((event) => (
                <InspectorListItem
                  key={event.id}
                  title={event.event_type}
                  description={event.description}
                  meta={`${formatDateTime(event.timestamp)}${event.actor ? ` · ${event.actor}` : ""}`}
                  onClick={() => {
                    if (!event.node_id) return;
                    const prefix = event.node_id[0];
                    setSelected({ type: prefix === "s" ? "step" : prefix === "g" ? "goal" : prefix === "v" ? "finding" : "fact", id: event.node_id });
                  }}
                />
              ))
            )}
          </div>
        )}
      </div>
    </aside>
  );
}

function FactEvidenceLinks({ factIds = [], onSelect, emptyLabel }) {
  if (!factIds.length) return <span className="evidence-empty">{emptyLabel}</span>;
  return (
    <span className="evidence-links">
      {factIds.map((factId) => (
        <button
          className="evidence-link"
          type="button"
          key={factId}
          onClick={() => onSelect({ type: "fact", id: factId })}
        >
          {factId}
        </button>
      ))}
    </span>
  );
}

function ProjectReviewScope({ detail, onSelect }) {
  const { t } = useI18n();
  const goals = detail.goals || [];
  const facts = detail.facts || [];
  const steps = detail.steps || [];
  const completedGoals = goals.filter((goal) => goal.status === "completed");
  const checkedSteps = steps.filter((step) => step.to || step.concluded_at);
  const notCheckedGoals = goals.filter((goal) => !steps.some((step) => step.goal_id === goal.id));
  const inconclusiveFacts = facts.filter((fact) => fact.test_result === "inconclusive");
  const unverifiedGoals = goals.filter((goal) => goal.status !== "completed");

  const scopeItems = (items, type, description) => items.length ? (
    <ul className="scope-list">
      {items.map((item) => (
        <li key={item.id}>
          <button type="button" className="evidence-link scope-link" onClick={() => onSelect({ type, id: item.id })}>
            {item.id}
          </button>
          <span>{description(item)}</span>
        </li>
      ))}
    </ul>
  ) : <p className="scope-empty">{t("scope.none")}</p>;

  return (
    <div className="detail-card review-scope-card">
      <section className="scope-section goal-completion-section">
        <h3>{t("scope.goalCompletion")}</h3>
        <p>{t("scope.goalCompletionHelp")}</p>
        {completedGoals.length ? completedGoals.map((goal) => (
          <div className="goal-completion-row" key={goal.id}>
            <button type="button" className="evidence-link scope-link" onClick={() => onSelect({ type: "goal", id: goal.id })}>
              {goal.id}
            </button>
            <span>{goal.completion_description || goal.description}</span>
            <FactEvidenceLinks factIds={goal.from} onSelect={onSelect} emptyLabel={t("inspector.none")} />
          </div>
        )) : <p className="scope-empty">{t("scope.none")}</p>}
      </section>
      <section className="scope-section">
        <h3>{t("scope.reviewScope")}</h3>
        <div className="scope-group">
          <h4>{t("scope.checked")}</h4>
          {scopeItems(checkedSteps, "step", (item) => item.description)}
        </div>
        <div className="scope-group">
          <h4>{t("scope.notChecked")}</h4>
          {scopeItems(notCheckedGoals, "goal", (item) => `${item.description} · ${t("scope.noStepsCreated")}`)}
        </div>
        <div className="scope-group">
          <h4>{t("scope.inconclusive")}</h4>
          {scopeItems(inconclusiveFacts, "fact", (item) => item.description)}
        </div>
      </section>
      <section className="scope-section unverified-section">
        <h3>{t("scope.unverified")}</h3>
        {scopeItems(unverifiedGoals, "goal", (item) => item.description)}
      </section>
    </div>
  );
}

function ProjectCampaignPanel({ campaign }) {
  const { t } = useI18n();
  if (!campaign) {
    return (
      <div className="detail-card project-campaign-card project-campaign-empty">
        <div className="project-campaign-head">
          <div>
            <span>{t("projects.campaignHeading")}</span>
            <h3>{t("projects.campaignUnavailable")}</h3>
          </div>
        </div>
        <p>{t("projects.campaignUnavailableHelp")}</p>
      </div>
    );
  }

  const goalMeta = goalStatusMeta(t, campaign.goal_status);
  const projectMeta = projectStatusBadgeMeta(t, campaign.project_status);

  return (
    <div className="detail-card project-campaign-card">
      <div className="project-campaign-head">
        <div>
          <span>{t("projects.campaignHeading")}</span>
          <h3>{t("campaign.currentSummary")}</h3>
        </div>
        <div className="project-campaign-badges">
          <Badge tone={goalMeta.tone}>{goalMeta.label}</Badge>
          <Badge tone={projectMeta.tone}>{projectMeta.label}</Badge>
        </div>
      </div>
      <p className="project-campaign-lead">{campaign.lead}</p>
      <p className="project-campaign-summary">{campaign.summary}</p>
      <div className="detail-grid project-campaign-stats">
        <MiniStat label={t("campaign.highValueVulnerabilities")} value={campaign.counts.high_value_vulnerabilities ?? t("common.notCollected")} />
        <MiniStat label={t("campaign.openSteps")} value={campaign.counts.open_steps} />
        <MiniStat label={t("campaign.blockers")} value={campaign.blockers.length} />
        <MiniStat label={t("campaign.nextSteps")} value={campaign.next_steps.length} />
      </div>
      {!!campaign.top_findings?.length && (
        <CampaignListBlock title={t("campaign.signals")}>
          {campaign.top_findings.map((finding) => (
            <article key={`${finding.source_type}-${finding.source_id}`} className="project-campaign-item">
              <div className="project-campaign-item-head">
                <strong title={finding.title}>{finding.title}</strong>
                <div className="project-campaign-inline">
                  {finding.severity && <Badge tone={findingBadgeTone(finding.severity)}>{localizedSeverityLabel(t, finding.severity)}</Badge>}
                  <Badge tone={findingConfidenceTone(finding.confidence)}>{confidenceLabel(t, finding.confidence)}</Badge>
                </div>
              </div>
              <p title={finding.summary}>{finding.summary}</p>
              <small>
                {finding.source_id} · {sourceLabel(t, finding.source_type)}
              </small>
            </article>
          ))}
        </CampaignListBlock>
      )}
      {!!campaign.open_steps?.length && (
        <CampaignListBlock title={t("campaign.openSteps")}>
          {campaign.open_steps.map((item, index) => (
            <article key={`open-intent-${index}`} className="project-campaign-item">
              <strong>{item}</strong>
            </article>
          ))}
        </CampaignListBlock>
      )}
      {!!campaign.blockers?.length && (
        <CampaignListBlock title={t("campaign.blockers")}>
          {campaign.blockers.map((item, index) => (
            <article key={`blocker-${index}`} className="project-campaign-item blocker">
              <strong>{item}</strong>
            </article>
          ))}
        </CampaignListBlock>
      )}
      {!!campaign.next_steps?.length && (
        <CampaignListBlock title={t("campaign.nextSteps")}>
          {campaign.next_steps.map((item, index) => (
            <article key={`next-step-${index}`} className="project-campaign-item next-step">
              <strong>{item}</strong>
            </article>
          ))}
        </CampaignListBlock>
      )}
    </div>
  );
}

function CampaignListBlock({ title, children }) {
  return (
    <section className="project-campaign-block">
      <header>
        <h4>{title}</h4>
      </header>
      <div className="project-campaign-list">{children}</div>
    </section>
  );
}

function projectStatusBadgeMeta(t, status) {
  return projectStatusMeta(t, status);
}

function findingBadgeTone(severity) {
  return SEVERITY_META[severity]?.tone || "muted";
}

function findingConfidenceTone(confidence) {
  if (confidence === "confirmed") return "success";
  if (confidence === "supported") return "info";
  return "warning";
}

function IntentModal({ title, fromIds, facts, onClose, onSubmit }) {
  const { t } = useI18n();
  const [form, setForm] = useState({
    from: fromIds,
    description: "",
    worker: "",
  });
  const [saving, setSaving] = useState(false);

  const submit = async (event) => {
    event.preventDefault();
    setSaving(true);
    try {
      await onSubmit({
        from: form.from,
        description: form.description,
        creator: HUMAN_WORKER,
        worker: form.worker || null,
      });
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal title={title || t("intent.title")} onClose={onClose}>
      <form className="stack-form modal-body" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <label>
          <span>{t("intent.inputFacts")}</span>
          <select
            multiple
            value={form.from}
            onChange={(event) =>
              setForm({ ...form, from: Array.from(event.target.selectedOptions).map((option) => option.value) })
            }
          >
            {facts.map((fact) => (
              <option key={fact.id} value={fact.id}>
                {fact.id} · {clampText(fact.description, 60)}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>{t("intent.description")}</span>
          <textarea
            rows={5}
            value={form.description}
            onChange={(event) => setForm({ ...form, description: event.target.value })}
            required
          />
        </label>
        <label>
          <span>{t("intent.worker")}</span>
          <input value={form.worker} onChange={(event) => setForm({ ...form, worker: event.target.value })} />
        </label>
        <div className="modal-footer">
          <button className="ghost-button" type="button" onClick={onClose}>
            {t("common.cancel")}
          </button>
          <button className="primary-button compact" type="submit" disabled={saving || !form.from.length}>
            {saving ? <Loader2 className="spin" size={18} /> : <Plus size={18} />}
            {t("intent.save")}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function TextActionModal({
  title,
  label,
  onClose,
  onSubmit,
  defaultValue = "",
  multiline = true,
  placeholder,
  submitLabel,
  cancelLabel,
}) {
  const { t } = useI18n();
  const resolvedSubmitLabel = submitLabel || t("intent.save");
  const resolvedCancelLabel = cancelLabel || t("common.cancel");
  const draftController = useRef(null);
  if (!draftController.current) {
    draftController.current = createTextActionDraftController(defaultValue);
  }
  const [text, setText] = useState(() => draftController.current.getText());
  const [saving, setSaving] = useState(false);
  const updateText = (nextText) => {
    draftController.current.setText(nextText);
    setText(nextText);
  };
  const submit = async (event) => {
    event.preventDefault();
    const prepared = draftController.current.prepare();
    setSaving(true);
    try {
      await onSubmit(prepared.text, prepared.submission.key);
    } finally {
      setSaving(false);
    }
  };
  return (
    <Modal title={title} onClose={onClose}>
      <form className="stack-form modal-body" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <label>
          <span>{label}</span>
          {multiline ? (
            <textarea
              rows={6}
              value={text}
              placeholder={placeholder}
              onChange={(event) => updateText(event.target.value)}
              autoFocus
              required
            />
          ) : (
            <input
              value={text}
              placeholder={placeholder}
              onChange={(event) => updateText(event.target.value)}
              autoFocus
              required
            />
          )}
        </label>
        <div className="modal-footer">
          <button className="ghost-button" type="button" onClick={onClose}>
            {resolvedCancelLabel}
          </button>
          <button className="primary-button compact" type="submit" disabled={saving}>
            {saving ? <Loader2 className="spin" size={18} /> : <Save size={18} />}
            {resolvedSubmitLabel}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function VulnerabilitiesPage({ route, runAction, setToast, confirmAction }) {
  const { t } = useI18n();
  const view = route?.view || "overview";
  const severityViews = {
    critical: "nav.criticalVulnerabilities",
    high: "nav.highVulnerabilities",
    medium: "nav.mediumVulnerabilities",
    low: "nav.lowVulnerabilities",
  };
  const statusViews = { confirmed: "nav.confirmedVulnerabilities", ignored: "nav.ignoredVulnerabilities" };
  const viewTitleKey = Object.hasOwn(severityViews, view)
    ? severityViews[view]
    : Object.hasOwn(statusViews, view)
      ? statusViews[view]
      : "nav.reportOverview";

  const [vulnerabilities, setVulnerabilities] = useState([]);
  const [projects, setProjects] = useState([]);
  const [reportTemplates, setReportTemplates] = useState([]);
  const [templateUploading, setTemplateUploading] = useState(false);
  const reportTemplateInputRef = useRef(null);
  const [filters, setFilters] = useState(() => {
    const fallback = { severity: "", project_id: "", status: "", search: route?.search || "", date_from: "", date_to: "" };
    if (typeof window === "undefined") return fallback;
    try {
      const raw = getBrowserStorage(window)?.getItem(VULN_FILTERS_STORAGE_KEY);
      const saved = raw ? JSON.parse(raw) : {};
      return { ...fallback, ...saved, search: route?.search || saved?.search || "" };
    } catch {
      return fallback;
    }
  });
  const [detailVulnId, setDetailVulnId] = useState(null);
  const [selectedIds, setSelectedIds] = useState([]);
  const [loading, setLoading] = useState(true);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);

  // The left sub-nav drives a severity or status filter via the URL view. The
  // in-page filter selects (project/search) still compose on top of it.
  const viewSeverity = Object.hasOwn(severityViews, view) ? view : "";
  const viewStatus = Object.hasOwn(statusViews, view) ? view : "";

  const query = useMemo(() => {
    const params = new URLSearchParams();
    const severity = viewSeverity || filters.severity;
    const status = viewStatus || filters.status;
    if (severity) params.set("severity", severity);
    if (filters.project_id) params.set("project_id", filters.project_id);
    if (status) params.set("status", status);
    const suffix = params.toString();
    return suffix ? `?${suffix}` : "";
  }, [filters.project_id, filters.severity, filters.status, viewSeverity, viewStatus]);

  // Serialize reads of one filter, but don't make a new filter wait for an old GET.
  const vulnerabilityReadGate = useMemo(createSerialReadGate, [query]);
  const activeReadGate = useRef(null);
  const requestGeneration = useRef(0);
  const load = useCallback(({ silent = false } = {}) => {
    if (activeReadGate.current !== vulnerabilityReadGate) return Promise.resolve();
    const generation = ++requestGeneration.current;
    const isCurrent = () => activeReadGate.current === vulnerabilityReadGate && requestGeneration.current === generation;
    if (!silent) setLoading(true);
    return vulnerabilityReadGate.run(async () => {
      if (!isCurrent()) return;
      try {
        const read = (path) => apiRequest(path, { timeoutMs: STATUS_READ_TIMEOUT_MS });
        const [list, projectList, templateList] = await Promise.all([
          read(`/api/vulnerabilities${query}`), read("/projects"), read("/api/report-templates").catch(() => []),
        ]);
        if (!isCurrent()) return;
        setVulnerabilities(list);
        setProjects(projectList);
        setReportTemplates(templateList);
      } catch (error) {
        if (isCurrent() && !silent) setToast(pageLoadErrorDescriptor(error, "vulnerabilities.loadFailed"));
      } finally {
        if (isCurrent()) setLoading(false);
      }
    });
  }, [query, setToast, vulnerabilityReadGate]);

  useLayoutEffect(() => {
    activeReadGate.current = vulnerabilityReadGate;
    setVulnerabilities([]);
    load();
    return () => { activeReadGate.current = null; };
  }, [load, vulnerabilityReadGate]);

  // When the global search navigates here with a ?q= term, reflect it in the
  // in-page search filter even if this page is already mounted.
  useEffect(() => {
    if (route?.search !== undefined) {
      setFilters((prev) => (prev.search === route.search ? prev : { ...prev, search: route.search || "" }));
    }
  }, [route?.search]);

  useEffect(() => startSerialRefresh(
    () => vulnerabilityReadGate.current ?? load({ silent: true }), { delayMs: 8000 },
  ), [load, vulnerabilityReadGate]);

  const refresh = async () => {
    await runAction({ messageKey: "vulnerabilities.refreshed" }, () => apiRequest("/api/vulnerabilities/refresh", { method: "POST" }));
    await load();
  };

  const exportMd = async ({ selected = [], title = "vulnerabilities" }) => {
    if (!selected.length) {
      setToast({ type: "warning", messageKey: "vulnerabilities.selectForExport" });
      return;
    }
    const params = new URLSearchParams({ format: "md" });
    params.set("vulnerability_ids", selected.join(","));
    await runAction({ messageKey: "vulnerabilities.mdExported" }, () => downloadFromApi(`/api/vulnerabilities/export?${params}`, `${title}.md`));
  };

  const uploadReportTemplate = async (event) => {
    const file = event.target.files?.[0];
    event.target.value = "";
    if (!file) return;
    if (!file.name.toLowerCase().endsWith(".docx")) {
      setToast({ type: "warning", messageKey: "vulnerabilities.templateMustBeDocx" });
      return;
    }
    setTemplateUploading(true);
    try {
      const content = await new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result).split(",", 2)[1] || "");
        reader.onerror = () => reject(Object.assign(new Error(), { messageKey: "vulnerabilities.templateReadFailed" }));
        reader.readAsDataURL(file);
      });
      await apiRequest("/api/report-templates", {
        method: "POST",
        body: { name: file.name.replace(/\.docx$/i, ""), filename: file.name, content_base64: content },
      });
      setToast({ type: "success", messageKey: "vulnerabilities.templateImported" });
      await load({ silent: true });
    } catch (error) {
      setToast({ type: "danger", ...toastMessage(error, { messageKey: "vulnerabilities.templateImportFailed" }) });
    } finally {
      setTemplateUploading(false);
    }
  };

  const exportTemplateReport = async () => {
    const active = reportTemplates.find((item) => item.is_active);
    if (!active) {
      setToast({ type: "warning", messageKey: "vulnerabilities.activeTemplateRequired" });
      return;
    }
    if (!filters.project_id) {
      setToast({ type: "warning", messageKey: "vulnerabilities.projectRequired" });
      return;
    }
    const project = projects.find((item) => item.id === filters.project_id);
    await runAction({ messageKey: "vulnerabilities.clientReportExported" }, () =>
      downloadFromApi(
        `/api/report-templates/${encodeURIComponent(active.id)}/export?project_id=${encodeURIComponent(filters.project_id)}`,
        clientReportDownloadFilename(project?.title),
      ),
    );
  };

  const updateVulnerabilityStatus = async (vuln, status) => {
    const messageKey = status === "ignored" ? "vulnerabilities.reviewIgnored" : "vulnerabilities.reviewConfirmed";
    await runAction({ messageKey }, () =>
      apiRequest(`/api/vulnerabilities/${encodeURIComponent(vuln.id)}/status`, {
        method: "PATCH",
        body: { status },
      }),
    );
    await load();
  };

  const updateSelectedStatus = async (status) => {
    if (!selectedIds.length) {
      setToast({ type: "warning", messageKey: "vulnerabilities.selectForReview" });
      return;
    }
    const messageKey = status === "ignored" ? "vulnerabilities.bulkIgnored" : "vulnerabilities.bulkConfirmed";
    const result = await runAction(null, () =>
      apiRequest("/api/vulnerabilities/batch/status", {
        method: "POST",
        body: { ids: selectedIds, status },
      }),
    );
    if (!result?.accepted) {
      setToast({ type: "warning", messageKey: "vulnerabilities.reviewUnsupported" });
      return;
    }
    setToast({ type: "success", messageKey });
    setSelectedIds([]);
    await load();
  };

  const visibleVulnerabilities = useMemo(() => {
    const term = filters.search.trim().toLowerCase();
    const from = filters.date_from;
    const to = filters.date_to;
    return vulnerabilities.filter((item) => {
      if (term) {
        const matched = [item.title, item.description, item.project_name, item.project_id, item.fact_id, item.source_worker]
          .filter(Boolean)
          .some((value) => String(value).toLowerCase().includes(term));
        if (!matched) return false;
      }
      const day = offsetDateKey(item.discovered_at, 0);
      if (from && day && day < from) return false;
      if (to && day && day > to) return false;
      return true;
    });
  }, [filters.search, filters.date_from, filters.date_to, vulnerabilities]);

  const filteredVulnCount = visibleVulnerabilities.length;
  const totalPages = Math.max(1, Math.ceil(filteredVulnCount / pageSize));
  const currentPage = Math.min(page, totalPages);
  const pagedVulnerabilities = useMemo(() => {
    const start = (currentPage - 1) * pageSize;
    return visibleVulnerabilities.slice(start, start + pageSize);
  }, [visibleVulnerabilities, currentPage, pageSize]);
  const pageStart = filteredVulnCount === 0 ? 0 : (currentPage - 1) * pageSize + 1;
  const pageEnd = Math.min(currentPage * pageSize, filteredVulnCount);
  const pageNumbers = useMemo(() => buildPageNumbers(currentPage, totalPages), [currentPage, totalPages]);
  const visibleSummary = useMemo(() => summarizeSeverity(visibleVulnerabilities), [visibleVulnerabilities]);
  const statusDistribution = useMemo(() => buildStatusDistribution(visibleVulnerabilities), [visibleVulnerabilities]);
  const visibleIds = useMemo(() => visibleVulnerabilities.map((item) => item.id), [visibleVulnerabilities]);
  const pageIds = useMemo(() => pagedVulnerabilities.map((item) => item.id), [pagedVulnerabilities]);

  // Active filter chips: each non-empty filter becomes a removable chip.
  // The clear fn drops just that one key, preserving the rest.
  const activeFilterChips = useMemo(() => {
    const chips = [];
    if (filters.project_id) {
      const proj = projects.find((p) => p.id === filters.project_id);
      chips.push({ key: "project_id", label: proj ? proj.title : filters.project_id });
    }
    const sev = viewSeverity || filters.severity;
    if (sev) chips.push({ key: "severity", label: localizedSeverityLabel(t, sev) });
    const st = viewStatus || filters.status;
    if (st) chips.push({ key: "status", label: reviewStatusLabel(t, st) });
    if (filters.date_from) chips.push({ key: "date_from", label: `${t("vulnerabilities.dateFrom")}: ${filters.date_from}` });
    if (filters.date_to) chips.push({ key: "date_to", label: `${t("vulnerabilities.dateTo")}: ${filters.date_to}` });
    return chips;
  }, [filters, projects, t, viewSeverity, viewStatus]);

  const clearFilter = (key) => setFilters((prev) => ({ ...prev, [key]: "" }));
  const allVisibleSelected = visibleIds.length > 0 && visibleIds.every((id) => selectedIds.includes(id));
  const allPageSelected = pageIds.length > 0 && pageIds.every((id) => selectedIds.includes(id));
  const detailVuln = useMemo(
    () => vulnerabilities.find((item) => item.id === detailVulnId) || null,
    [detailVulnId, vulnerabilities],
  );

  useEffect(() => {
    if (typeof window === "undefined") return;
    try {
      getBrowserStorage(window)?.setItem(VULN_FILTERS_STORAGE_KEY, JSON.stringify(filters));
    } catch {
      // Filter persistence is optional in storage-restricted browsers.
    }
  }, [filters]);

  useEffect(() => {
    setSelectedIds((prev) => prev.filter((id) => visibleIds.includes(id)));
  }, [visibleIds]);

  useEffect(() => {
    if (detailVulnId && !vulnerabilities.some((item) => item.id === detailVulnId)) {
      setDetailVulnId(null);
    }
  }, [detailVulnId, vulnerabilities]);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const pendingId = window.sessionStorage.getItem(VULN_FOCUS_STORAGE_KEY);
    if (!pendingId || !visibleVulnerabilities.length) return;
    const focusIndex = visibleVulnerabilities.findIndex((item) => String(item.id) === pendingId);
    if (focusIndex === -1) return;
    setPage(Math.floor(focusIndex / pageSize) + 1);
    setDetailVulnId(pendingId);
    window.sessionStorage.removeItem(VULN_FOCUS_STORAGE_KEY);
  }, [pageSize, visibleVulnerabilities]);

  // Reset to the first page whenever the result set or page size changes.
  useEffect(() => {
    setPage(1);
  }, [query, filters.search, filters.date_from, filters.date_to, pageSize]);

  // Keep the current page within bounds if the total shrinks.
  useEffect(() => {
    setPage((prev) => Math.min(prev, totalPages));
  }, [totalPages]);

  const toggleSelected = (id) => {
    setSelectedIds((prev) => (prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id]));
  };

  const togglePageSelected = () => {
    setSelectedIds((prev) =>
      allPageSelected ? prev.filter((id) => !pageIds.includes(id)) : Array.from(new Set([...prev, ...pageIds])),
    );
  };

  const toggleVisibleSelected = () => {
    setSelectedIds((prev) =>
      allVisibleSelected ? prev.filter((id) => !visibleIds.includes(id)) : Array.from(new Set([...prev, ...visibleIds])),
    );
  };

  const openDetail = (id) => setDetailVulnId(id);

  const closeDetail = () => setDetailVulnId(null);

  if (view === "export-records") {
    return <ExportRecordsView setToast={setToast} confirmAction={confirmAction} />;
  }

  return (
    <>
      <PageHeader
        compact
        title={`${t("nav.vulnerabilityReports")} / ${t(viewTitleKey)}`}
        subtitle={t("vulnerabilities.subtitle")}
        actions={<div className="button-row">
          <input ref={reportTemplateInputRef} type="file" accept=".docx" hidden onChange={uploadReportTemplate} />
          <button className="primary-outline compact" type="button" disabled={templateUploading} onClick={() => reportTemplateInputRef.current?.click()}>
            {templateUploading ? <Loader2 className="spin" size={17} /> : <FileText size={17} />}
            {t("vulnerabilities.importTemplate")}
          </button>
          <button className="primary-button compact report-export-button" type="button" onClick={exportTemplateReport}>
            <Download size={18} />
            {t("vulnerabilities.generateClientReport")}
          </button>
        </div>}
      />
      <section className="content-wrap vulnerability-report-page">
        <div className="notice-banner info">
          <FileText size={18} />
          <div>
            <strong>{reportTemplates.find((item) => item.is_active)?.name || t("vulnerabilities.noTemplate")}</strong>
            <span>{t("vulnerabilities.templateHelp")}</span>
          </div>
        </div>
        <div className="report-summary-grid">
          <VulnerabilitySummaryCard icon={ShieldAlert} label={t(severityViews.critical)} value={visibleSummary.critical || 0} tone="critical" />
          <VulnerabilitySummaryCard icon={AlertTriangle} label={t(severityViews.high)} value={visibleSummary.high || 0} tone="high" />
          <VulnerabilitySummaryCard icon={AlertCircle} label={t(severityViews.medium)} value={visibleSummary.medium || 0} tone="medium" />
          <VulnerabilitySummaryCard icon={ShieldCheck} label={t(severityViews.low)} value={visibleSummary.low || 0} tone="low" />
          <VulnerabilitySummaryCard icon={CheckCheck} label={reviewStatusLabel(t, "confirmed")} value={statusDistribution.confirmed || 0} tone="success" />
        </div>
        <div className="vuln-filter-bar">
          <div className="vuln-search-row">
            <label className="vuln-search">
              <Search size={15} />
              <input
                value={filters.search}
                onChange={(event) => setFilters({ ...filters, search: event.target.value })}
                placeholder={t("search.vulnerabilitiesPlaceholder")}
                aria-label={t("vulnerabilities.search")}
              />
              {filters.search && (
                <button
                  type="button"
                  className="vuln-search-clear"
                  aria-label={t("common.clearSearch")}
                  onClick={() => setFilters((prev) => ({ ...prev, search: "" }))}
                >
                  <X size={13} />
                </button>
              )}
            </label>
            <span className="vuln-result-count">
              {filteredVulnCount > 0
                ? t("vulnerabilities.results", { count: filteredVulnCount })
                : t("search.noResults")}
            </span>
            <button
              className="ghost-button compact filter-reset"
              type="button"
              disabled={!filteredVulnCount && !filters.search && activeFilterChips.length === 0}
              onClick={() => setFilters({ severity: "", project_id: "", status: "", search: "", date_from: "", date_to: "" })}
            >
              <X size={14} />
              {t("vulnerabilities.resetFilters")}
            </button>
          </div>
          <div className="vuln-filter-row">
            <label className="vuln-filter-field">
              <select aria-label={t("vulnerabilities.project")} value={filters.project_id} onChange={(event) => setFilters({ ...filters, project_id: event.target.value })}>
                <option value="">{t("vulnerabilities.project")}</option>
                {projects.map((project) => (
                  <option key={project.id} value={project.id}>
                    {project.title}
                  </option>
                ))}
              </select>
            </label>
            <label className="vuln-filter-field">
              <select
                aria-label={t("vulnerabilities.severity")}
                value={viewSeverity || filters.severity}
                disabled={!!viewSeverity}
                onChange={(event) => setFilters({ ...filters, severity: event.target.value })}
              >
                <option value="">{t("vulnerabilities.severity")}</option>
                {Object.keys(SEVERITY_META).map((key) => (
                  <option key={key} value={key}>
                    {localizedSeverityLabel(t, key)}
                  </option>
                ))}
              </select>
            </label>
            <label className="vuln-filter-field">
              <select
                aria-label={t("vulnerabilities.reviewStatus")}
                value={viewStatus || filters.status}
                disabled={!!viewStatus}
                onChange={(event) => setFilters({ ...filters, status: event.target.value })}
              >
                <option value="">{t("vulnerabilities.reviewStatus")}</option>
                <option value="confirmed">{reviewStatusLabel(t, "confirmed")}</option>
                <option value="ignored">{reviewStatusLabel(t, "ignored")}</option>
              </select>
            </label>
            <label className="vuln-filter-field vuln-date-field">
              <input
                type="date"
                aria-label={t("vulnerabilities.dateFrom")}
                value={filters.date_from}
                max={filters.date_to || undefined}
                onChange={(event) => setFilters({ ...filters, date_from: event.target.value })}
              />
              <span className="vuln-date-sep"><ChevronRight size={12} /></span>
              <input
                type="date"
                aria-label={t("vulnerabilities.dateTo")}
                value={filters.date_to}
                min={filters.date_from || undefined}
                onChange={(event) => setFilters({ ...filters, date_to: event.target.value })}
              />
            </label>
            {activeFilterChips.map((chip) => (
              <button
                key={chip.key}
                type="button"
                className="vuln-chip"
                onClick={() => clearFilter(chip.key)}
                title={t("vulnerabilities.removeFilter")}
              >
                {chip.label}
                <X size={12} />
              </button>
            ))}
          </div>
        </div>
        {loading ? (
          <EmptyState icon={Loader2} title={t("vulnerabilities.loading")} />
        ) : visibleVulnerabilities.length === 0 ? (
          <EmptyState icon={CheckCircle2} title={t("vulnerabilities.empty")} subtitle={t("vulnerabilities.emptyHelp")} />
        ) : (
          <article className="vuln-table-card vuln-table-card-full">
            <header className="vuln-table-title">
              <div>
                <h2>{t("vulnerabilities.list")}</h2>
                <p>{t("vulnerabilities.listHelp")}</p>
              </div>
              <div className="button-row">
                <button className="ghost-button compact" type="button" disabled={!pageIds.length} onClick={togglePageSelected}>
                  {allPageSelected ? t("vulnerabilities.deselectPage") : t("vulnerabilities.selectPage")}
                </button>
                <button className="ghost-button compact" type="button" disabled={!visibleIds.length} onClick={toggleVisibleSelected}>
                  {allVisibleSelected ? t("vulnerabilities.deselectResults") : t("vulnerabilities.selectResults")}
                </button>
              </div>
            </header>
            {selectedIds.length > 0 && (
              <div className="vuln-bulk-bar">
                <div className="vuln-bulk-summary">
                  <strong>{t("vulnerabilities.selected", { count: selectedIds.length })}</strong>
                  <span>{allVisibleSelected ? t("vulnerabilities.resultsSelected") : t("vulnerabilities.moreSelection")}</span>
                </div>
                <div className="button-row vuln-bulk-actions">
                  <button className="ghost-button compact" type="button" onClick={() => updateSelectedStatus("confirmed")}>
                    <CheckCircle2 size={15} />
                    {t("vulnerabilities.confirmSelected")}
                  </button>
                  <button className="ghost-button compact warning" type="button" onClick={() => updateSelectedStatus("ignored")}>
                    <X size={15} />
                    {t("vulnerabilities.ignoreSelected")}
                  </button>
                  <button
                    className="primary-outline compact"
                    type="button"
                    onClick={() => exportMd({ selected: selectedIds, title: "rabbit-vulnerabilities-batch" })}
                  >
                    <Download size={15} />
                    {t("vulnerabilities.exportSelected")}
                  </button>
                  <button className="ghost-button compact" type="button" onClick={() => setSelectedIds([])}>
                    {t("vulnerabilities.clearSelection")}
                  </button>
                </div>
              </div>
            )}
            <div className="vuln-table-scroll">
              <div className="vuln-table-head">
                <span />
                <span>{t("vulnerabilities.name")}</span>
                <span>{t("vulnerabilities.project")}</span>
                <span>{t("vulnerabilities.severity")}</span>
                <span>{t("vulnerabilities.reviewStatus")}</span>
                <span>{t("vulnerabilities.discoveredAt")}</span>
                <span>{t("common.actions")}</span>
              </div>
              <div className="vuln-table-body">
                {pagedVulnerabilities.map((vuln) => (
                  <VulnerabilityItem
                    key={vuln.id}
                    vuln={vuln}
                    selected={selectedIds.includes(vuln.id)}
                    active={detailVulnId === vuln.id}
                    onSelect={() => toggleSelected(vuln.id)}
                    onOpen={() => openDetail(vuln.id)}
                    onExport={() => exportMd({ selected: [vuln.id], title: `${vuln.project_id}-${vuln.finding_id || vuln.fact_id || vuln.id}` })}
                    onStatusChange={(status) => updateVulnerabilityStatus(vuln, status)}
                  />
                ))}
              </div>
            </div>
            <footer className="vuln-table-footer">
              <span className="vuln-table-footer-meta">
                {filteredVulnCount > 0
                  ? t("vulnerabilities.pageRange", { count: filteredVulnCount, start: pageStart, end: pageEnd })
                  : t("vulnerabilities.total", { count: filteredVulnCount })}
              </span>
              <div className="vuln-table-footer-controls">
                <label className="pagination-size">
                  <select aria-label={t("vulnerabilities.pageSize")} value={pageSize} onChange={(event) => setPageSize(Number(event.target.value))}>
                    {[10, 20, 50, 100].map((size) => (
                      <option key={size} value={size}>
                        {t("projects.itemsPerPage", { count: size })}
                      </option>
                    ))}
                  </select>
                </label>
                <div className="pagination">
                  <button
                    type="button"
                    aria-label={t("projects.previousPage")}
                    disabled={currentPage <= 1}
                    onClick={() => setPage((prev) => Math.max(1, prev - 1))}
                  >
                    <ChevronRight size={14} />
                  </button>
                  {pageNumbers.map((item, index) =>
                    item === "..." ? (
                      <span key={`gap-${index}`}>...</span>
                    ) : (
                      <button
                        key={item}
                        className={cn(item === currentPage && "active")}
                        type="button"
                        aria-label={t("vulnerabilities.page", { page: item })}
                        aria-current={item === currentPage ? "page" : undefined}
                        onClick={() => setPage(item)}
                      >
                        {item}
                      </button>
                    ),
                  )}
                  <button
                    type="button"
                    aria-label={t("projects.nextPage")}
                    disabled={currentPage >= totalPages}
                    onClick={() => setPage((prev) => Math.min(totalPages, prev + 1))}
                  >
                    <ChevronRight size={14} />
                  </button>
                </div>
              </div>
            </footer>
          </article>
        )}
      </section>
      {detailVuln && (
        <VulnerabilityDrawer
          vuln={detailVuln}
          onClose={closeDetail}
          onExport={() => exportMd({ selected: [detailVuln.id], title: `${detailVuln.project_id}-${detailVuln.finding_id || detailVuln.fact_id || detailVuln.id}` })}
          onStatusChange={(status) => updateVulnerabilityStatus(detailVuln, status)}
        />
      )}
    </>
  );
}

function ExportRecordsView({ setToast, confirmAction }) {
  const { t, formatDateTime } = useI18n();
  const [records, setRecords] = useState([]);
  const [loading, setLoading] = useState(true);
  const [busyId, setBusyId] = useState(null);

  const load = useCallback(async ({ silent = false } = {}) => {
    if (!silent) setLoading(true);
    try {
      const list = await apiRequest("/api/vulnerabilities/export-records");
      setRecords(Array.isArray(list) ? list : []);
    } catch (error) {
      if (!silent) setToast(pageLoadErrorDescriptor(error, "exportRecords.loadFailed"));
    } finally {
      if (!silent) setLoading(false);
    }
  }, [setToast]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    const timer = window.setInterval(() => load({ silent: true }), 8000);
    return () => window.clearInterval(timer);
  }, [load]);

  const formatLabels = { md: "Markdown", markdown: "Markdown", json: "JSON", csv: "CSV", pdf: "PDF", docx: "Word", word: "Word" };

  const redownload = async (record) => {
    setBusyId(record.id);
    try {
      const params = new URLSearchParams();
      params.set("format", record.format || "md");
      if (record.project_id) params.set("project_id", record.project_id);
      if (record.severity) params.set("severity", record.severity);
      if (record.status) params.set("status", record.status);
      if (record.vulnerability_ids) params.set("vulnerability_ids", record.vulnerability_ids);
      await downloadFromApi(`/api/vulnerabilities/export?${params}`, record.filename);
      setToast({ type: "success", messageKey: "exportRecords.exported" });
      await load({ silent: true });
    } catch (error) {
      setToast({ type: "danger", ...toastMessage(error, { messageKey: "exportRecords.exportFailed" }) });
    } finally {
      setBusyId(null);
    }
  };

  const removeRecord = async (record) => {
    const ok = await confirmAction({
      title: { messageKey: "exportRecords.deleteTitle" },
      message: { messageKey: "exportRecords.deleteMessage", messageParams: { filename: record.filename } },
      tone: "danger",
      confirmLabel: { messageKey: "exportRecords.delete" },
    });
    if (!ok) return;
    try {
      await apiRequest(`/api/vulnerabilities/export-records/${record.id}`, { method: "DELETE" });
      setToast({ type: "success", messageKey: "exportRecords.deleted" });
      await load({ silent: true });
    } catch (error) {
      setToast({ type: "danger", ...toastMessage(error, { messageKey: "exportRecords.deleteFailed" }) });
    }
  };

  const clearAll = async () => {
    const ok = await confirmAction({
      title: { messageKey: "exportRecords.clearTitle" },
      message: { messageKey: "exportRecords.clearMessage" },
      tone: "danger",
      confirmLabel: { messageKey: "exportRecords.clear" },
    });
    if (!ok) return;
    try {
      await apiRequest("/api/vulnerabilities/export-records", { method: "DELETE" });
      setToast({ type: "success", messageKey: "exportRecords.cleared" });
      await load({ silent: true });
    } catch (error) {
      setToast({ type: "danger", ...toastMessage(error, { messageKey: "exportRecords.clearFailed" }) });
    }
  };

  return (
    <>
      <PageHeader
        compact
        title={`${t("nav.vulnerabilityReports")} / ${t("nav.exportRecords")}`}
        subtitle={t("exportRecords.subtitle")}
      />
      <section className="content-wrap vulnerability-report-page">
        <article className="vuln-table-card export-records-card">
          <header className="vuln-table-title">
            <div>
              <h2>{t("nav.exportRecords")}</h2>
              <p>{t("exportRecords.listHelp")}</p>
            </div>
            <div className="button-row">
              <button
                className="ghost-button compact danger"
                type="button"
                disabled={!records.length}
                onClick={clearAll}
              >
                <Trash2 size={15} />
                {t("exportRecords.clear")}
              </button>
              <button className="ghost-button compact" type="button" onClick={() => load()}>
                <RefreshCw size={15} />
                {t("common.refresh")}
              </button>
            </div>
          </header>
          <div className="export-records-head">
            <span>{t("exportRecords.exportedAt")}</span>
            <span>{t("exportRecords.scope")}</span>
            <span>{t("exportRecords.format")}</span>
            <span>{t("exportRecords.count")}</span>
            <span>{t("exportRecords.filename")}</span>
            <span>{t("common.actions")}</span>
          </div>
          <div className="export-records-body">
            {loading ? (
              <EmptyState icon={Loader2} title={t("exportRecords.loading")} />
            ) : records.length === 0 ? (
              <EmptyState icon={Download} title={t("exportRecords.empty")} subtitle={t("exportRecords.emptyHelp")} />
            ) : (
              records.map((record) => (
                <div className="export-records-row" key={record.id}>
                  <time>{formatDateTime(record.created_at)}</time>
                  <div className="export-scope-cell">
                    <strong>{record.scope}</strong>
                    {record.project_name && <span>{record.project_name}</span>}
                  </div>
                  <span><Badge tone="info">{Object.hasOwn(formatLabels, record.format) ? formatLabels[record.format] : record.format}</Badge></span>
                  <span className="export-count">{record.vulnerability_count}</span>
                  <code title={record.filename}>{record.filename}</code>
                  <div className="button-row export-record-actions">
                    <button
                      className="table-action"
                      type="button"
                      title={t("exportRecords.download")}
                      aria-label={t("exportRecords.download")}
                      disabled={busyId === record.id}
                      onClick={() => redownload(record)}
                    >
                      {busyId === record.id ? <Loader2 className="spin" size={15} /> : <Download size={15} />}
                    </button>
                    <button
                      className="table-action danger"
                      type="button"
                      title={t("exportRecords.delete")}
                      aria-label={t("exportRecords.delete")}
                      onClick={() => removeRecord(record)}
                    >
                      <Trash2 size={15} />
                    </button>
                  </div>
                </div>
              ))
            )}
          </div>
        </article>
      </section>
    </>
  );
}

function summarizeSeverity(items) {
  return items.reduce(
    (acc, item) => {
      acc[item.severity] = (acc[item.severity] || 0) + 1;
      return acc;
    },
    { critical: 0, high: 0, medium: 0, low: 0 },
  );
}

function buildVulnerabilityTrend(items, now = new Date()) {
  // Build a fixed seven-day window from Seoul calendar keys.
  const dayKeys = [];
  const byKey = new Map();
  for (let offset = 6; offset >= 0; offset -= 1) {
    const key = offsetDateKey(now, -offset);
    dayKeys.push(key);
    byKey.set(key, {
      date: key,
      label: key.slice(5),
      total: 0,
      critical: 0,
      high: 0,
      medium: 0,
      low: 0,
    });
  }
  items.forEach((item) => {
    const key = offsetDateKey(item.discovered_at, 0);
    const entry = byKey.get(key);
    if (!entry) return;
    entry.total += 1;
    if (entry[item.severity] !== undefined) entry[item.severity] += 1;
  });
  return dayKeys.map((key) => byKey.get(key));
}

function buildSeverityTop(items, limit = 5) {
  const rank = { critical: 0, high: 1, medium: 2, low: 3 };
  return [...items]
    .sort((a, b) => {
      const byRank = (rank[a.severity] ?? 9) - (rank[b.severity] ?? 9);
      if (byRank !== 0) return byRank;
      return String(b.discovered_at || "").localeCompare(String(a.discovered_at || ""));
    })
    .slice(0, limit);
}

function buildPageNumbers(current, total) {
  // Compact pager: always show first/last, current ±1, with ellipsis gaps.
  if (total <= 7) {
    return Array.from({ length: total }, (_, index) => index + 1);
  }
  const pages = new Set([1, total, current, current - 1, current + 1]);
  const sorted = [...pages].filter((page) => page >= 1 && page <= total).sort((a, b) => a - b);
  const result = [];
  let prev = 0;
  for (const page of sorted) {
    if (page - prev > 1) result.push("...");
    result.push(page);
    prev = page;
  }
  return result;
}

function buildStatusDistribution(items) {
  return items.reduce(
    (acc, item) => {
      if (item.status === "ignored") acc.ignored += 1;
      else acc.confirmed += 1;
      acc.total += 1;
      return acc;
    },
    { total: 0, confirmed: 0, ignored: 0 },
  );
}

function VulnerabilityTrend({ data }) {
  const { t } = useI18n();
  const series = [
    ["critical", localizedSeverityLabel(t, "critical"), "#ff375f"],
    ["high", localizedSeverityLabel(t, "high"), "#ff7a1a"],
    ["medium", localizedSeverityLabel(t, "medium"), "#f5b700"],
    ["low", localizedSeverityLabel(t, "low"), "#0a84ff"],
  ];
  const hasData = data.some((item) => item.total > 0);
  const max = Math.max(1, ...data.flatMap((item) => series.map(([key]) => item[key] || 0)));
  const width = 280;
  const height = 120;
  const padX = 6;
  const innerW = width - padX * 2;
  const pointX = (index) => (data.length <= 1 ? width / 2 : padX + (index / (data.length - 1)) * innerW);
  const pointY = (value) => height - ((value || 0) / max) * (height - 18) - 9;
  const toPoints = (key) => data.map((item, index) => `${pointX(index)},${pointY(item[key])}`).join(" ");
  return (
    <section className="vuln-analysis-card">
      <header>
        <h3>{t("dashboard.vulnerabilityTrend")}</h3>
        <span>{t("dashboard.lastSevenDays")}</span>
      </header>
      {!hasData ? (
        <p className="analysis-empty">{t("dashboard.noRecentDiscoveries")}</p>
      ) : (
        <>
          <svg className="trend-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={t("dashboard.vulnerabilityTrendChart")}>
            {series.map(([key, label, color]) => (
              <polyline
                key={key}
                points={toPoints(key)}
                fill="none"
                stroke={color}
                strokeWidth="2.4"
                strokeLinecap="round"
                strokeLinejoin="round"
                aria-label={label}
              />
            ))}
            {data.map((item, index) =>
              series.map(([key, label, color]) => (
                <circle
                  key={`${item.date}-${key}`}
                  cx={pointX(index)}
                  cy={pointY(item[key])}
                  r="2.8"
                  fill={color}
                  aria-label={t("dashboard.trendPoint", {
                    date: item.date,
                    severity: label,
                    count: item[key] || 0,
                  })}
                />
              )),
            )}
          </svg>
          <div className="trend-axis">
            {data.map((item) => (
              <span key={`axis-${item.date}`}>{item.label}</span>
            ))}
          </div>
          <div className="trend-legend">
            {series.map(([key, label, color]) => (
              <span key={key}>
                <i style={{ background: color }} />
                <strong>{data.reduce((sum, item) => sum + (item[key] || 0), 0)}</strong>
                {label}
              </span>
            ))}
          </div>
        </>
      )}
    </section>
  );
}

function SeverityTopList({ items, onSelect }) {
  const { t } = useI18n();
  return (
    <section className="vuln-analysis-card severity-top-card">
      <header>
        <h3>{t("dashboard.severityTop")}</h3>
        <span>{t("dashboard.vulnerabilityCount", { count: items.length })}</span>
      </header>
      <div className="severity-top-list">
        {items.length === 0 ? (
          <p className="analysis-empty">{t("dashboard.noVulnerabilities")}</p>
        ) : (
          items.map((item, index) => {
            const meta = severityMeta(t, item.severity);
            return (
              <button
                key={`top-${item.id}`}
                className={cn("severity-top-item", onSelect && "linked")}
                type="button"
                onClick={() => onSelect?.(item)}
              >
                <span className="severity-top-rank">{index + 1}</span>
                <span className={cn("status-badge", meta.tone)}>{meta.label}</span>
                <strong title={item.title}>{clampText(item.title, 30)}</strong>
                <code>{item.fact_id}</code>
              </button>
            );
          })
        )}
      </div>
    </section>
  );
}

function VulnerabilityStatusDistribution({ data }) {
  const { t } = useI18n();
  const total = Math.max(0, data.total || 0);
  const confirmed = data.confirmed || 0;
  const ignored = data.ignored || 0;
  const radius = 36;
  const circumference = 2 * Math.PI * radius;
  const confirmedLength = total ? (confirmed / total) * circumference : 0;
  const ignoredLength = total ? (ignored / total) * circumference : 0;
  return (
    <section className="vuln-analysis-card status-distribution-card">
      <header>
        <h3>{t("dashboard.statusDistribution")}</h3>
        <span>{t("dashboard.liveData")}</span>
      </header>
      {total === 0 ? (
        <p className="analysis-empty">{t("dashboard.noStatusData")}</p>
      ) : (
        <div className="status-distribution">
          <svg viewBox="0 0 96 96" role="img" aria-label={t("dashboard.vulnerabilityStatusChart")}>
            <circle className="donut-track" cx="48" cy="48" r={radius} />
            <circle
              className="donut-segment confirmed"
              cx="48"
              cy="48"
              r={radius}
              strokeDasharray={`${confirmedLength} ${circumference - confirmedLength}`}
            />
            <circle
              className="donut-segment ignored"
              cx="48"
              cy="48"
              r={radius}
              strokeDasharray={`${ignoredLength} ${circumference - ignoredLength}`}
              strokeDashoffset={-confirmedLength}
            />
            <text x="48" y="45" textAnchor="middle">
              {total}
            </text>
            <text x="48" y="59" textAnchor="middle" className="donut-caption">
              {t("dashboard.total")}
            </text>
          </svg>
          <div className="status-distribution-list">
            <span>
              <i className="status-dot confirmed" />
              {t("review.confirmed")}
              <strong>{confirmed}</strong>
            </span>
            <span>
              <i className="status-dot ignored" />
              {t("review.ignored")}
              <strong>{ignored}</strong>
            </span>
          </div>
        </div>
      )}
    </section>
  );
}

function VulnerabilityItem({ vuln, selected, active, onSelect, onOpen, onExport, onStatusChange }) {
  const { t, formatDateTime } = useI18n();
  const meta = severityMeta(t, vuln.severity);
  const ignored = vuln.status === "ignored";
  const statusActionLabel = t(ignored ? "vulnerability.restoreConfirmed" : "vulnerability.markIgnored");
  return (
    <article className={cn("vuln-table-item", ignored && "ignored", active && "active")}>
      <div
        className="vuln-table-row"
        role="button"
        tabIndex={0}
        aria-label={`${t("vulnerability.openDetails")}: ${vuln.title}`}
        onClick={onOpen}
        onKeyDown={(event) => {
          if (shouldOpenVulnerabilityFromKey(event)) {
            event.preventDefault();
            onOpen();
          }
        }}
      >
        <label className="vuln-select" onClick={(event) => event.stopPropagation()}>
          <input type="checkbox" aria-label={`${t("vulnerability.select")}: ${vuln.title}`} checked={selected} onChange={onSelect} />
        </label>
        <div className="vuln-name-cell">
          <div className="vuln-meta">
            <span>{vuln.fact_id}</span>
          </div>
          <button
            className="vuln-title-button"
            type="button"
            title={vuln.title}
            onClick={(event) => {
              event.stopPropagation();
              onOpen();
            }}
          >
            <span className="vuln-title-text">{vuln.title}</span>
          </button>
        </div>
        <div className="vuln-project-cell">
          <strong>{vuln.project_name}</strong>
          <span>{vuln.project_id}</span>
        </div>
        <div>
          <Badge tone={meta.tone}>{meta.label}</Badge>
        </div>
        <div>
          <Badge tone={ignored ? "muted" : "success"}>{reviewStatusLabel(t, vuln.status)}</Badge>
        </div>
        <time>{formatDateTime(vuln.discovered_at)}</time>
        <div className="button-row vuln-table-actions" onClick={(event) => event.stopPropagation()}>
          <button className="table-inline-action detail" type="button" onClick={onOpen} title={t("vulnerability.openDetails")} aria-label={t("vulnerability.openDetails")}>
            <Eye size={14} />
            {t("inspector.details")}
          </button>
          <button
            className="table-inline-action"
            type="button"
            onClick={onExport}
            title={t("vulnerability.export")}
            aria-label={t("vulnerability.export")}
          >
            <Download size={14} />
          </button>
          <button
            className={cn("table-inline-action", ignored ? "success" : "warning")}
            type="button"
            onClick={() => onStatusChange(ignored ? "confirmed" : "ignored")}
            title={statusActionLabel}
            aria-label={statusActionLabel}
          >
            {ignored ? <CheckCircle2 size={14} /> : <X size={14} />}
          </button>
        </div>
      </div>
    </article>
  );
}

function VulnerabilityDrawer({ vuln, onClose, onExport, onStatusChange }) {
  const { t, formatDateTime } = useI18n();
  const meta = severityMeta(t, vuln.severity);
  const ignored = vuln.status === "ignored";
  const [reportDraft, setReportDraft] = useState(null);
  const [reportLoading, setReportLoading] = useState(true);
  const [reportRefreshing, setReportRefreshing] = useState(false);
  const [reportError, setReportError] = useState("");
  const [reportHint, setReportHint] = useState("");
  const [screenshotEvidence, setScreenshotEvidence] = useState([]);
  const [screenshotUploading, setScreenshotUploading] = useState(false);
  const screenshotInputRef = useRef(null);
  const activeVulnIdRef = useRef(vuln.id);
  const regenerateSeqRef = useRef(0);
  activeVulnIdRef.current = vuln.id;

  const loadScreenshotEvidence = useCallback(async () => {
    const requestedVulnId = vuln.id;
    try {
      const items = await apiRequest(`/api/vulnerabilities/${encodeURIComponent(vuln.id)}/evidence`);
      if (activeVulnIdRef.current === requestedVulnId) setScreenshotEvidence(items);
    } catch {
      if (activeVulnIdRef.current === requestedVulnId) setScreenshotEvidence([]);
    }
  }, [vuln.id]);

  const uploadScreenshotEvidence = async (event) => {
    const file = event.target.files?.[0];
    event.target.value = "";
    if (!file) return;
    setScreenshotUploading(true);
    try {
      const content = await new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result).split(",", 2)[1] || "");
        reader.onerror = () => reject(Object.assign(new Error(), { messageKey: "vulnerability.screenshotReadFailed" }));
        reader.readAsDataURL(file);
      });
      await apiRequest(`/api/vulnerabilities/${encodeURIComponent(vuln.id)}/evidence/screenshot`, {
        method: "POST",
        body: { filename: file.name, mime_type: file.type, content_base64: content },
      });
      setReportHint({ messageKey: "vulnerability.screenshotSaved" });
      await loadScreenshotEvidence();
    } catch (error) {
      setReportHint(vulnerabilityReportErrorDescriptor(error, "vulnerability.screenshotUploadFailed"));
    } finally {
      setScreenshotUploading(false);
    }
  };

  // Anchor nav: scroll a section into view inside the drawer content pane.
  // Uses button onClick (not <a href="#id">) so we don't mutate the URL hash,
  // which would be picked up by the hash router and navigate away.
  const scrollDrawerTo = useCallback((sectionId) => {
    const el = document.getElementById(sectionId);
    if (!el) return;
    el.scrollIntoView({ behavior: "smooth", block: "start" });
    // briefly highlight the target section for affordance
    el.classList.add("drawer-section-flash");
    window.setTimeout(() => el.classList.remove("drawer-section-flash"), 700);
  }, []);

  const regenerateReportDraft = useCallback(async () => {
    const requestedVulnId = vuln.id;
    const seq = ++regenerateSeqRef.current;
    const isCurrent = () => activeVulnIdRef.current === requestedVulnId && regenerateSeqRef.current === seq;
    setReportRefreshing(true);
    setReportHint({ messageKey: "reportDraft.regenerating" });
    try {
      const payload = await apiRequest(
        `/api/vulnerabilities/${encodeURIComponent(vuln.id)}/report?use_model=1`,
      );
      if (!isCurrent()) return;
      if (payload?.composer_source === "model") {
        setReportDraft(payload);
        setReportError("");
        setReportHint(reportModelReadyDescriptor(payload.composer_model));
      } else {
        setReportHint({ messageKey: "reportDraft.modelNoResponse" });
      }
    } catch (error) {
      if (!isCurrent()) return;
      if (!reportDraft) {
        setReportError(vulnerabilityReportErrorDescriptor(error, "reportDraft.loadFailed"));
      }
      setReportHint(vulnerabilityReportErrorDescriptor(error, "reportDraft.modelUnavailable"));
    } finally {
      if (isCurrent()) setReportRefreshing(false);
    }
  }, [reportDraft, vuln.id]);

  useEffect(() => {
    const onKeyDown = (event) => {
      if (event.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose]);

  useEffect(() => {
    let cancelled = false;
    setReportLoading(true);
    setReportRefreshing(false);
    setReportError("");
    setReportHint("");

    const load = async () => {
      try {
        // Only fetch the template version on open — fast (~1s) and gives
        // the user something to read immediately. The LLM-enhanced version
        // (use_model=1) is slow (~80s on glm-5.2) and is triggered on demand
        // by the regenerate button, not auto-fired on every drawer open.
        const payload = await apiRequest(`/api/vulnerabilities/${encodeURIComponent(vuln.id)}/report`);
        if (cancelled) return;
        setReportDraft(payload);
        const composerSource = payload?.composer_source;
        if (composerSource === "model") {
          setReportHint(reportModelReadyDescriptor(payload.composer_model));
        } else if (!composerSource || composerSource === "template") {
          setReportHint({ messageKey: "reportDraft.templateReady" });
        } else {
          setReportHint("");
        }
      } catch (error) {
        if (cancelled) return;
        setReportDraft(null);
        setReportError(vulnerabilityReportErrorDescriptor(error, "reportDraft.loadFailed"));
      } finally {
        if (!cancelled) {
          setReportLoading(false);
        }
      }
    };

    load();
    return () => {
      cancelled = true;
      regenerateSeqRef.current += 1;
    };
  }, [vuln.id]);

  useEffect(() => {
    loadScreenshotEvidence();
  }, [loadScreenshotEvidence]);

  return (
    <div className="drawer-backdrop" role="presentation" onClick={onClose}>
      <aside
        className="drawer-panel vulnerability-drawer"
        role="dialog"
        aria-modal="true"
        aria-label={`${t("vulnerability.details")} ${vuln.fact_id}`}
        onClick={(event) => event.stopPropagation()}
      >
        <header className="drawer-header">
          <div className="drawer-heading">
            <div className="drawer-kicker">
              <span className="drawer-fact-id">{vuln.fact_id}</span>
              <Badge tone={meta.tone}>{meta.label}</Badge>
              <Badge tone={ignored ? "muted" : "success"}>{reviewStatusLabel(t, vuln.status)}</Badge>
            </div>
            <h2>{vuln.title}</h2>
            <p>
              {vuln.project_name} · <span className="mono">{vuln.project_id}</span> · {t("vulnerabilities.discoveredAt")} {formatDateTime(vuln.discovered_at)}
            </p>
          </div>
          <button className="icon-button drawer-close" type="button" onClick={onClose} aria-label={t("common.closeModal")}>
            <X size={18} />
          </button>
        </header>
        <div className="drawer-body drawer-dual">
          <nav className="drawer-anchor-nav" aria-label={t("vulnerability.detailsNav")}>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-narrative")}>{t("reportDraft.title")}</button>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-info")}>{t("vulnerability.overview")}</button>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-description")}>{t("vulnerability.proofDescription")}</button>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-evidence")}>{t("vulnerability.evidence")}</button>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-packets")}>{t("vulnerability.proofPackets")}</button>
            <button type="button" className="drawer-anchor-link" onClick={() => scrollDrawerTo("vuln-process")}>{t("vulnerability.discoveryProcess")}</button>
          </nav>
          <div className="drawer-content">
            <section id="vuln-narrative" className="drawer-section">
              <VulnerabilityNarrativeCard
                report={reportDraft}
                loading={reportLoading}
                refreshing={reportRefreshing}
                error={reportError}
                hint={reportHint}
                onRefresh={regenerateReportDraft}
              />
            </section>
            <section id="vuln-info" className="drawer-section">
              <h4>{t("vulnerability.overview")}</h4>
              <div className="drawer-info-grid">
                <InfoBox label={t("vulnerabilities.project")} value={`${vuln.project_name} (${vuln.project_id})`} />
                <InfoBox label={t("vulnerability.confirmedFact")} value={vuln.fact_id} />
                <InfoBox label={t("vulnerability.sourceStep")} value={vuln.source_step_id || "-"} />
                <InfoBox label={t("inspector.worker")} value={vuln.source_worker || "-"} />
              </div>
            </section>
            <section id="vuln-description" className="drawer-section">
              <h4>{t("vulnerability.proofDescription")}</h4>
              <p className="soft-box">{vuln.description || t("vulnerability.notRecorded")}</p>
            </section>
            <section id="vuln-evidence" className="drawer-section">
              <div className="section-title-row">
                <h4>{t("vulnerability.evidence")}</h4>
                <input ref={screenshotInputRef} type="file" accept="image/png,image/jpeg" hidden onChange={uploadScreenshotEvidence} />
                <button className="primary-outline compact" type="button" disabled={screenshotUploading} onClick={() => screenshotInputRef.current?.click()}>
                  {screenshotUploading ? <Loader2 className="spin" size={14} /> : <Eye size={14} />}
                  {t("vulnerability.addScreenshot")}
                </button>
              </div>
              <div className="evidence-list">
                {(vuln.evidence?.length ? vuln.evidence : [t("vulnerability.notRecorded")]).map((item, index) => (
                  <p key={`${item}-${index}`}>{item}</p>
                ))}
              </div>
              {!!screenshotEvidence.length && (
                <p className="muted-copy">{t("vulnerability.screenshotCount", { count: screenshotEvidence.length })}</p>
              )}
            </section>
            <section id="vuln-packets" className="drawer-section">
              <h4>{t("vulnerability.proofPackets")}</h4>
              <div className="packet-list">
                {(vuln.proof_packets || []).length === 0 ? (
                  <p className="soft-box">{t("vulnerability.noProofPackets")}</p>
                ) : (
                  vuln.proof_packets.map((packet, index) => (
                    <ProofPacket key={`${packet.title}-${index}`} packet={packet} index={index} />
                  ))
                )}
              </div>
            </section>
            <section id="vuln-process" className="drawer-section">
              <h4>{t("vulnerability.discoveryProcess")}</h4>
              <div className="process-list">
                {(vuln.process || []).length === 0 ? (
                  <p className="soft-box">{t("vulnerability.noProcess")}</p>
                ) : (
                  (vuln.process || []).map((step, index) => (
                    <article className="process-step" key={`${step.id}-${index}`}>
                      <span className="process-node" />
                      <div className="process-body">
                        <div className="process-head">
                          <strong>
                            {step.label || step.type || t("vulnerability.processStep")} {step.id || ""}
                          </strong>
                          {(step.worker || step.time) && (
                            <small>
                              {step.worker || ""} {step.time ? `· ${formatDateTime(step.time)}` : ""}
                            </small>
                          )}
                        </div>
                        <p>{step.description || t("vulnerability.noDescription")}</p>
                      </div>
                    </article>
                  ))
                )}
              </div>
            </section>
          </div>
        </div>
        <footer className="drawer-footer">
          <button className="ghost-button compact" type="button" onClick={onClose}>
            {t("common.close")}
          </button>
          <div className="drawer-footer-actions">
            <button
              className="ghost-button compact"
              type="button"
              onClick={regenerateReportDraft}
              disabled={reportLoading || reportRefreshing}
            >
              {reportRefreshing ? <Loader2 className="spin" size={16} /> : <Sparkles size={16} />}
              {t("reportDraft.regenerate")}
            </button>
            <button className="primary-outline compact" type="button" onClick={onExport}>
              <Download size={16} />
              {t("vulnerability.export")}
            </button>
            <button
              className={cn("ghost-button compact", ignored ? "success" : "warning")}
              type="button"
              onClick={() => onStatusChange(ignored ? "confirmed" : "ignored")}
            >
              {ignored ? <CheckCircle2 size={16} /> : <X size={16} />}
              {t(ignored ? "vulnerability.restoreConfirmed" : "vulnerability.markIgnored")}
            </button>
          </div>
        </footer>
      </aside>
    </div>
  );
}

// Proof packet card with copy buttons + collapsible long request/response.
// Pure-client: uses navigator.clipboard, no API. Falls back to a textarea
// select hack when clipboard API is unavailable (older browsers / non-HTTPS).
function ProofPacket({ packet, index }) {
  const { t } = useI18n();
  const request = packet.request || "";
  const response = packet.response || "";
  const [expanded, setExpanded] = useState(false);
  const [copied, setCopied] = useState(null); // "request" | "response" | null

  const copy = async (label, text) => {
    if (!text) return;
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
      } else {
        const ta = document.createElement("textarea");
        ta.value = text;
        ta.style.position = "fixed";
        ta.style.opacity = "0";
        document.body.appendChild(ta);
        ta.select();
        document.execCommand("copy");
        document.body.removeChild(ta);
      }
      setCopied(label);
      window.setTimeout(() => setCopied(null), 1400);
    } catch {
      setCopied(null);
    }
  };

  const longRequest = request.split("\n").length > 12;
  const longResponse = response.split("\n").length > 12;

  return (
    <article className="packet-card">
      <header className="packet-head">
        <strong>{packet.title || t("proofPacket.title", { count: index + 1 })}</strong>
      </header>
      <div className="packet-block">
        <div className="packet-block-head">
          <span>{t("proofPacket.request")}</span>
          <button
            type="button"
            className="packet-copy"
            onClick={() => copy("request", request)}
            disabled={!request}
            aria-label={t("proofPacket.copyRequest")}
          >
            {copied === "request" ? <Check size={13} /> : <Copy size={13} />}
            {copied === "request" ? t("common.copied") : t("common.copy")}
          </button>
        </div>
        <pre className={cn(!expanded && longRequest && "collapsed")}>{request || t("vulnerability.notRecorded")}</pre>
        {longRequest && (
          <button type="button" className="packet-toggle" aria-expanded={expanded} onClick={() => setExpanded((v) => !v)}>
            {expanded ? t("proofPacket.collapse") : t("proofPacket.expand", { count: request.split("\n").length })}
          </button>
        )}
      </div>
      <div className="packet-block">
        <div className="packet-block-head">
          <span>{t("proofPacket.response")}</span>
          <button
            type="button"
            className="packet-copy"
            onClick={() => copy("response", response)}
            disabled={!response}
            aria-label={t("proofPacket.copyResponse")}
          >
            {copied === "response" ? <Check size={13} /> : <Copy size={13} />}
            {copied === "response" ? t("common.copied") : t("common.copy")}
          </button>
        </div>
        <pre className={cn(!expanded && longResponse && "collapsed")}>{response || t("vulnerability.notRecorded")}</pre>
        {longResponse && (
          <button type="button" className="packet-toggle" aria-expanded={expanded} onClick={() => setExpanded((v) => !v)}>
            {expanded ? t("proofPacket.collapse") : t("proofPacket.expand", { count: response.split("\n").length })}
          </button>
        )}
      </div>
      {packet.note && <p className="packet-note">{packet.note}</p>}
    </article>
  );
}

function VulnerabilityNarrativeCard({ report, loading, refreshing, error, hint, onRefresh }) {
  const { t } = useI18n();
  const errorMessage = resolveLocalizedMessage(error, t);
  const hintMessage = resolveLocalizedMessage(hint, t);
  const composerSource = report?.composer_source;
  const statusChip = loading
    ? "loading"
    : error
      ? "error"
      : composerSource === "model"
        ? "model"
        : refreshing
          ? "enhancing"
          : report
            ? "template"
            : "empty";
  const statusKey = {
    loading: "reportDraft.generating",
    error: "reportDraft.unavailable",
    model: "reportDraft.model",
    enhancing: "reportDraft.enhancing",
    template: "reportDraft.template",
    empty: "reportDraft.waiting",
  }[statusChip];
  const modelLabel = statusChip === "model" && report?.composer_model ? ` · ${report.composer_model}` : "";
  const statusLabel = statusChip === "template" && composerSource && composerSource !== "template"
    ? composerSource
    : `${t(statusKey)}${modelLabel}`;
  return (
    <section className="drawer-section report-draft-section">
      <div className="report-draft-head">
        <div className="report-draft-heading">
          <h4>{t("reportDraft.title")}</h4>
          <span className={cn("report-draft-chip", statusChip)}>{statusLabel}</span>
        </div>
        <button
          className="ghost-button compact"
          type="button"
          onClick={onRefresh}
          disabled={loading || refreshing}
        >
          {refreshing ? <Loader2 className="spin" size={15} /> : <RefreshCw size={15} />}
          {t("reportDraft.regenerate")}
        </button>
      </div>
      {!!hintMessage && hintMessage !== statusLabel && <small className="report-draft-hint">{hintMessage}</small>}
      {loading ? (
        <div className="report-draft-card report-draft-loading">
          <Loader2 className="spin" size={16} />
          <span>{t("reportDraft.loading")}</span>
        </div>
      ) : error ? (
        <div className="report-draft-card report-draft-error">
          <strong>{t("reportDraft.unavailableTitle")}</strong>
          <p>{errorMessage}</p>
        </div>
      ) : !report ? (
        <div className="report-draft-card report-draft-error">
          <strong>{t("reportDraft.unavailableTitle")}</strong>
          <p>{t("reportDraft.emptyHelp")}</p>
        </div>
      ) : (
        <div className="report-draft-card">
          <div className="report-draft-summary">
            <span className="report-draft-type">{report.vulnerability_type}</span>
            <p>{report.executive_summary}</p>
          </div>
          {!!report.attack_surface?.length && (
            <div className="report-draft-block">
              <h5>{t("reportDraft.attackSurface")}</h5>
              <div className="report-draft-tags">
                {report.attack_surface.map((item) => (
                  <span key={item}>{item}</span>
                ))}
              </div>
            </div>
          )}
          <div className="report-draft-block">
            <h5>{t("reportDraft.proof")}</h5>
            <p>{report.vulnerability_proof}</p>
          </div>
          {!!report.exploit_script ? (
            <div className="report-draft-block">
              <h5>{t("reportDraft.exploitScript")}</h5>
              <div className="exploit-script-card">
                <div className="exploit-script-head">
                  <span>{t("reportDraft.pythonScript")}</span>
                  <button
                    type="button"
                    className="packet-copy"
                    onClick={() => {
                      const text = report.exploit_script.replace(/^```[A-Za-z0-9_+-]*[ \t]*\r?\n([\s\S]*?)\r?\n?```\s*$/, "$1");
                      if (navigator.clipboard?.writeText) {
                        navigator.clipboard.writeText(text);
                      }
                    }}
                    aria-label={t("reportDraft.copyScript")}
                  >
                    <Copy size={13} />
                    {t("common.copy")}
                  </button>
                </div>
                <pre className="exploit-script-pre">{report.exploit_script.replace(/^```[A-Za-z0-9_+-]*[ \t]*\r?\n([\s\S]*?)\r?\n?```\s*$/, "$1")}</pre>
              </div>
            </div>
          ) : (
            <div className="report-draft-block muted">
              <h5>{t("reportDraft.exploitScript")}</h5>
              <p className="soft-box">{t("reportDraft.noScriptHelp")}</p>
            </div>
          )}
          {!!report.proof_points?.length && (
            <div className="report-draft-block">
              <h5>{t("reportDraft.proofPoints")}</h5>
              <div className="report-draft-points">
                {report.proof_points.map((point) => (
                  <article key={`${point.label}-${point.content}`}>
                    <strong>{point.label}</strong>
                    <p>{point.content}</p>
                  </article>
                ))}
              </div>
            </div>
          )}
          <div className="report-draft-two-col">
            <div className="report-draft-block">
              <h5>{t("reportDraft.impact")}</h5>
              <p>{report.impact}</p>
            </div>
            <div className="report-draft-block">
              <h5>{t("reportDraft.rootCause")}</h5>
              <p>{report.root_cause}</p>
            </div>
          </div>
          {!!report.evidence_highlights?.length && (
            <div className="report-draft-block">
              <h5>{t("vulnerability.evidence")}</h5>
              <ul className="report-draft-list">
                {report.evidence_highlights.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
          )}
          {!!report.remediation?.length && (
            <div className="report-draft-block">
              <h5>{t("reportDraft.remediation")}</h5>
              <ul className="report-draft-list">
                {report.remediation.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
          )}
          {!!report.operator_notes?.length && (
            <div className="report-draft-block muted">
              <h5>{t("reportDraft.notes")}</h5>
              <ul className="report-draft-list">
                {report.operator_notes.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
          )}
        </div>
      )}
    </section>
  );
}

function InfoBox({ label, value }) {
  return (
    <div className="info-box">
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

function decideWaitTone(waitSeconds) {
  if (waitSeconds >= 300) return "danger";
  if (waitSeconds >= 60) return "warning";
  return "muted";
}

function DecideQueuePanel() {
  const { t } = useI18n();
  const [schedulerState, setSchedulerState] = useState(null);

  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        const nextState = await apiRequest("/api/scheduler/state");
        if (active) setSchedulerState(nextState);
      } catch {
        // Worker status remains usable while the dispatcher report is unavailable.
      }
    };
    load();
    const timer = window.setInterval(load, 5000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  const queue = schedulerState?.decide_queue || [];
  const running = schedulerState?.decide_running || [];
  return (
    <section className="decide-queue-panel" aria-label={t("worker.decideQueue")}>
      <header>
        <div>
          <h2>{t("worker.decideQueue")}</h2>
          <p>{t("worker.decideQueueSummary", { running: running.length, waiting: queue.length })}</p>
        </div>
        <Brain size={20} />
      </header>
      {schedulerState?.stale && (
        <div className="decide-queue-stale">
          {schedulerState.age_seconds == null
            ? t("worker.dispatcherReportUnavailable")
            : t("worker.dispatcherReportStale", { seconds: schedulerState.age_seconds })}
        </div>
      )}
      <div className="decide-queue-list">
        {running.map((item, index) => (
          <article className="decide-queue-item running" key={`${item.project_id}-${item.worker}-${index}`}>
            <Brain size={17} />
            <strong>{item.project_id}</strong>
            <span>{t("worker.decideRunning", { worker: item.worker })}</span>
            {item.running_seconds != null && (
              <time>{t("worker.decideRunningSeconds", { seconds: item.running_seconds })}</time>
            )}
            {item.backlog > 0 && (
              <span className="decide-queue-backlog">
                {t("worker.decideBacklog", { count: item.backlog })}
              </span>
            )}
          </article>
        ))}
        {queue.map((item) => (
          <article
            className={cn("decide-queue-item", "waiting", decideWaitTone(item.wait_seconds))}
            key={item.project_id}
          >
            <Clock size={17} />
            <strong>{item.project_id}</strong>
            <span>{decideReasonLabel(t, item.reason)}</span>
            <time>{t("worker.decideWaitingSeconds", { seconds: item.wait_seconds })}</time>
            {item.backlog > 0 && (
              <span className="decide-queue-backlog">
                {t("worker.decideBacklog", { count: item.backlog })}
              </span>
            )}
          </article>
        ))}
        {schedulerState && queue.length === 0 && running.length === 0 && (
          <p className="decide-queue-empty">{t("worker.decideQueueEmpty")}</p>
        )}
        {!schedulerState && <p className="decide-queue-empty">{t("common.loading")}</p>}
      </div>
    </section>
  );
}

function WorkersPage({ runAction, setToast, confirmAction }) {
  const { t, formatDateTime, formatRelative, formatTimeOfDay } = useI18n();
  const [workers, setWorkers] = useState([]);
  const [config, setConfig] = useState(null);
  const [observability, setObservability] = useState(null);
  const [history, setHistory] = useState({});
  const [expanded, setExpanded] = useState({});
  const [editor, setEditor] = useState(null);
  const [lastUpdated, setLastUpdated] = useState(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [batchTesting, setBatchTesting] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [statusFilter, setStatusFilter] = useState("all");
  const [searchTerm, setSearchTerm] = useState("");
  const [viewMode, setViewMode] = useState("grid");
  const [selectedWorker, setSelectedWorker] = useState(null);

  const load = useCallback(async ({ background = false } = {}) => {
    if (background) setRefreshing(true);
    try {
      const [statusList, configPayload, observabilityPayload] = await Promise.all([
        apiRequest("/api/workers").catch((error) => {
          setToast({ type: "warning", ...workerLoadErrorDescriptor(error, "worker.statusUnavailable") });
          return [];
        }),
        apiRequest("/api/workers/config").catch((error) => {
          setToast({ type: "warning", ...workerLoadErrorDescriptor(error, "worker.configUnavailable") });
          return null;
        }),
        apiRequest("/api/workers/observability").catch(() => null),
      ]);
      setWorkers(statusList);
      setConfig(configPayload);
      setObservability(observabilityPayload);
      setLastUpdated(new Date());
    } finally {
      setLoading(false);
      if (background) setRefreshing(false);
    }
  }, [setToast]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    const preset = consumeRoutePreset(WORKER_PRESET_STORAGE_KEY);
    if (preset?.status) setStatusFilter(String(preset.status));
  }, []);

  useEffect(() => {
    if (!autoRefresh) return undefined;
    const timer = window.setInterval(() => {
      load({ background: true }).catch(() => {});
    }, 15000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, load]);

  const statusByName = useMemo(() => new Map(workers.map((worker) => [worker.name, worker])), [workers]);
  const visibleWorkers = useMemo(() => {
    const configured = config?.workers || [];
    const names = new Set(configured.map((worker) => worker.name));
    const statusOnly = workers.filter((worker) => !names.has(worker.name)).map((worker) => ({ ...worker, env: {} }));
    return [...configured, ...statusOnly];
  }, [config, workers]);
  const configuredNames = useMemo(() => new Set((config?.workers || []).map((worker) => worker.name)), [config]);
  const workerCards = useMemo(() => {
    return visibleWorkers.map((worker) => {
      const live = statusByName.get(worker.name) || worker;
      const statusKey = live.status || (worker.enabled === false ? "disabled" : "offline");
      const statusMeta = workerStatusMeta(t, statusKey);
      const taskTypes = worker.task_types?.length ? worker.task_types : [...TASK_TYPES];
      return {
        worker,
        live,
        statusKey,
        statusMeta,
        isManaged: configuredNames.has(worker.name),
        modelLabel: workerModelLabel(t, worker),
        runtimeLabel: workerRuntimeLabel(worker),
        heartbeatLabel: live.last_heartbeat_seconds_ago === null
          ? t("worker.noTaskHeartbeat")
          : formatRelative(live.last_heartbeat_seconds_ago),
        taskTypes,
        searchBlob: [
          worker.name,
          worker.type,
          workerModelSearchText(t, worker),
          workerRuntimeLabel(worker),
          statusMeta.label,
          taskTypes.join(" "),
          live.current_task || "",
        ]
          .join(" ")
          .toLowerCase(),
      };
    });
  }, [configuredNames, statusByName, t, visibleWorkers]);
  const workerCounts = useMemo(() => {
    const counts = { total: workerCards.length, online: 0, idle: 0, running: 0, offline: 0, disabled: 0, tasks: 0, statusAvailable: true };
    for (const card of workerCards) {
      if (card.statusKey === "unknown") counts.statusAvailable = false;
      if (card.statusKey === "busy") counts.running += 1;
      if (card.statusKey === "idle") counts.idle += 1;
      if (card.statusKey === "idle" || card.statusKey === "busy") counts.online += 1;
      if (card.statusKey === "offline") counts.offline += 1;
      if (card.statusKey === "disabled") counts.disabled += 1;
      counts.tasks += card.live.tasks_completed || 0;
    }
    if (!counts.statusAvailable) {
      counts.online = null;
      counts.idle = null;
      counts.running = null;
      counts.offline = null;
    }
    return counts;
  }, [workerCards]);
  const statusTabs = useMemo(
    () => [
      { key: "all", label: t("projects.all"), count: workerCounts.total, tone: "info" },
      { key: "online", label: t("dashboard.online"), count: workerCounts.online, tone: "success" },
      { key: "idle", label: workerStatusLabel(t, "idle"), count: workerCounts.idle, tone: "info" },
      { key: "offline", label: workerStatusLabel(t, "offline"), count: workerCounts.offline, tone: "danger" },
      { key: "disabled", label: workerStatusLabel(t, "disabled"), count: workerCounts.disabled, tone: "muted" },
    ],
    [t, workerCounts],
  );
  const filteredWorkers = useMemo(() => {
    const keyword = searchTerm.trim().toLowerCase();
    const rank = { busy: 0, idle: 1, offline: 2, disabled: 3, unknown: 4 };
    return workerCards
      .filter((card) => {
        if (statusFilter === "online" && !["idle", "busy"].includes(card.statusKey)) return false;
        if (statusFilter !== "all" && statusFilter !== "online" && card.statusKey !== statusFilter) return false;
        if (keyword && !card.searchBlob.includes(keyword)) return false;
        return true;
      })
      .sort((left, right) => {
        const rankDelta = (rank[left.statusKey] ?? 99) - (rank[right.statusKey] ?? 99);
        if (rankDelta !== 0) return rankDelta;
        return right.live.tasks_completed - left.live.tasks_completed || left.worker.name.localeCompare(right.worker.name);
      });
  }, [searchTerm, statusFilter, workerCards]);

  const saveWorkers = async (nextWorkers, label = { messageKey: "worker.configSaved" }) => {
    const updated = await runAction(label, () =>
      apiRequest("/api/workers/config", { method: "PUT", body: { workers: nextWorkers } }),
    );
    setConfig(updated);
    await load({ background: true });
  };

  const setEnabled = async (worker, enabled) => {
    if (!config) return;
    const next = config.workers.map((item) => (item.name === worker.name ? { ...item, enabled } : item));
    await saveWorkers(next, { messageKey: enabled ? "worker.enabled" : "worker.disabled" });
  };

  const testWorker = async (worker) => {
    const source = config?.workers?.find((item) => item.name === worker.name) || worker;
    const result = await runAction(null, () =>
      apiRequest("/api/workers/config/test", { method: "POST", body: { worker: normalizeWorkerForSave(source) } }),
    );
    setToast({
      type: result.ok ? "success" : "danger",
      ...(result.ok
        ? workerTestSuccessMessage(source, result.worker_name)
        : workerTestFailureDescriptor(result)),
    });
  };

  const loadHistory = async (workerName) => {
    if (history[workerName]) return;
    const rows = await runAction(null, () => apiRequest(`/api/workers/${encodeURIComponent(workerName)}/history`));
    setHistory((prev) => ({ ...prev, [workerName]: rows }));
  };

  const toggleHistory = async (workerName) => {
    const open = !expanded[workerName];
    setExpanded((prev) => ({ ...prev, [workerName]: open }));
    if (open) await loadHistory(workerName);
  };

  const saveEditor = async (worker) => {
    if (!config) return;
    const normalized = normalizeWorkerForSave(worker);
    const exists = config.workers.some((item) => item.name === normalized.name);
    const next = exists
      ? config.workers.map((item) => (item.name === normalized.name ? normalized : item))
      : [...config.workers, normalized];
    await saveWorkers(next, { messageKey: exists ? "worker.updated" : "worker.added" });
    setEditor(null);
  };

  const deleteWorker = async (worker) => {
    if (!config) return;
    const ok = await confirmAction({
      title: { messageKey: "worker.deleteTitle" },
      message: { messageKey: "worker.deleteMessage", messageParams: { worker: worker.name } },
      tone: "danger",
      confirmLabel: { messageKey: "worker.delete" },
    });
    if (!ok) return;
    await saveWorkers(config.workers.filter((item) => item.name !== worker.name), { messageKey: "worker.deleted" });
    setEditor(null);
  };
  const openEditorForWorker = (worker) => {
    if (configuredNames.has(worker.name)) {
      setEditor(worker);
      return;
    }
    setEditor(workerDraftFromStatus(worker, config?.workers || []));
  };
  const testVisibleWorkers = async () => {
    if (!filteredWorkers.length || batchTesting) return;
    setBatchTesting(true);
    let ok = 0;
    const failed = [];
    const testedWorkers = [];
    try {
      for (const card of filteredWorkers) {
        try {
          const source = config?.workers?.find((item) => item.name === card.worker.name) || card.worker;
          testedWorkers.push(source);
          const result = await apiRequest("/api/workers/config/test", {
            method: "POST",
            body: { worker: normalizeWorkerForSave(source) },
          });
          if (result.ok) ok += 1;
          else failed.push(result.worker_name || card.worker.name);
        } catch {
          failed.push(card.worker.name);
        }
      }
      setToast({
        type: failed.length ? "warning" : "success",
        ...(failed.length
          ? { messageKey: "worker.batchTestFailed", messageParams: { ok, failed: failed.length } }
          : batchWorkerTestSuccessMessage(testedWorkers, ok)),
      });
    } finally {
      setBatchTesting(false);
      await load({ background: true });
    }
  };

  return (
    <>
      <section className="content-wrap workers-console-page">
        <section className="workers-console-shell">
          <div className="workers-console-head">
            <div className="workers-console-title">
              <span className="workers-console-mark">
                <Monitor size={28} />
              </span>
              <div>
                <h1>{t("nav.workers")}</h1>
                <p>{t("worker.subtitle")}</p>
              </div>
            </div>
            <div className="workers-console-actions">
              <label className="workers-search">
                <Search size={16} />
                <input
                  value={searchTerm}
                  onChange={(event) => setSearchTerm(event.target.value)}
                  placeholder={t("worker.searchPlaceholder")}
                  aria-label={t("worker.search")}
                />
              </label>
              <button
                className="primary-button compact"
                type="button"
                disabled
                title={t("worker.hostOwned")}
              >
                <Plus size={18} />
                {t("worker.add")}
              </button>
              <button className="ghost-button compact" type="button" disabled={!filteredWorkers.length || batchTesting} onClick={testVisibleWorkers}>
                <Activity size={16} />
                {batchTesting ? t("worker.testing") : t("worker.batchTest")}
              </button>
              <button className="ghost-button compact" type="button" onClick={() => load({ background: true })} disabled={refreshing}>
                <RefreshCw className={refreshing ? "spin" : ""} size={16} />
                {t("common.refresh")}
              </button>
            </div>
          </div>
        <DecideQueuePanel />
        {loading ? (
          <EmptyState icon={Loader2} title={t("worker.loading")} />
        ) : visibleWorkers.length === 0 ? (
          <EmptyState
            icon={Bot}
            title={t("worker.empty")}
            subtitle={t("worker.emptyHelp")}
            action={
              <button
                className="primary-button compact"
                type="button"
                disabled
                title={t("worker.hostOwned")}
              >
                <Plus size={18} />
                {t("worker.add")}
              </button>
            }
          />
        ) : (
          <>
            <div className="workers-overview-grid">
              <WorkerOverviewCard tone="success" label={t("dashboard.onlineWorkers")} value={workerCounts.online ?? t("common.notCollected")} subtitle={t("dashboard.onlineWorkersHelp")} />
              <WorkerOverviewCard tone="muted" label={t("worker.offlineWorkers")} value={workerCounts.offline ?? t("common.notCollected")} subtitle={t("worker.waitingRecovery")} />
              <WorkerOverviewCard tone="info" label={t("worker.runningTasks")} value={workerCounts.running ?? t("common.notCollected")} subtitle={t("worker.runningTasksHelp")} />
              <WorkerOverviewCard tone="violet" label={t("worker.totalTasks")} value={workerCounts.tasks} subtitle={t("worker.completedTasksHelp")} />
            </div>
            {observability && (
              <div className="workers-observability-grid">
                <section className="workers-observability-card">
                  <header>
                    <h3>{t("worker.capacity")}</h3>
                    <span>{t("worker.liveLimits")}</span>
                  </header>
                  <div className="workers-observability-stats">
                    <MiniStat label={t("worker.maxConcurrency")} value={observability.summary?.max_workers} />
                    <MiniStat label={t("worker.runningTasks")} value={observability.summary?.running_tasks} />
                    <MiniStat label={t("worker.runningProjects")} value={observability.summary?.running_projects} />
                    <MiniStat label={t("worker.projectConcurrencyLimit")} value={observability.summary?.max_project_workers} />
                  </div>
                </section>
                <section className="workers-observability-card">
                  <header>
                    <h3>{t("worker.recentOutcomes")}</h3>
                    <span>{t("worker.taskHistory")}</span>
                  </header>
                  <div className="workers-outcome-grid">
                    <MiniStat label={outcomeLabel(t, "success")} value={observability.outcomes?.success} />
                    <MiniStat label={outcomeLabel(t, "failed")} value={observability.outcomes?.failed} />
                    <MiniStat label={outcomeLabel(t, "rejected")} value={observability.outcomes?.rejected} />
                    <MiniStat label={outcomeLabel(t, "released")} value={observability.outcomes?.released} />
                  </div>
                </section>
                <section className="workers-observability-card">
                  <header>
                    <h3>{t("worker.taskTypes")}</h3>
                    <span>{t("worker.recentTaskCount", { count: 40 })}</span>
                  </header>
                  {(observability.task_mix || []).length === 0 ? (
                    <p className="analysis-empty">{t("worker.noTaskMix")}</p>
                  ) : (
                    <div className="workers-task-mix">
                      {observability.task_mix.map((item) => (
                        <div key={item.task_type} className="workers-task-mix-item">
                          <span>{item.task_type}</span>
                          <strong>{item.count}</strong>
                        </div>
                      ))}
                    </div>
                  )}
                </section>
                <section className="workers-observability-card">
                  <header>
                    <h3>{t("worker.scheduling")}</h3>
                    <span>{observability.rejections?.length
                      ? t("worker.backoffCount", { count: observability.rejections.length })
                      : t("worker.runningTasks")}</span>
                  </header>
                  {(observability.rejections || []).length > 0 ? (
                    <div className="workers-observability-list">
                      {observability.rejections.map((item, index) => (
                        <article key={`${item.worker_name}-${item.project_id}-${index}`}>
                          <strong>{item.worker_name}</strong>
                          <span>{item.project_name} · {item.task_type}</span>
                          <small>{item.seconds_remaining
                            ? t("common.retryAfterSeconds", { count: Math.round(item.seconds_remaining) })
                            : t("worker.waitingRecovery")}</small>
                        </article>
                      ))}
                    </div>
                  ) : (observability.running_tasks || []).length > 0 ? (
                    <div className="workers-observability-list">
                      {observability.running_tasks.map((item, index) => (
                        <article key={`${item.worker_name}-${item.project_id}-${index}`}>
                          <strong>{item.worker_name}</strong>
                          <span title={item.current_task}>{item.current_task}</span>
                          <small>{item.project_name} · {item.task_type}</small>
                        </article>
                      ))}
                    </div>
                  ) : (observability.recent_history || []).length > 0 ? (
                    <div className="workers-observability-list">
                      {observability.recent_history.slice(0, 4).map((item, index) => (
                        <article key={`${item.worker_name}-${item.started_at}-${index}`}>
                          <strong>{item.worker_name}</strong>
                          <span>{item.project_name} · {item.task_type}</span>
                          <small>{outcomeLabel(t, item.outcome)} · {formatDateTime(item.started_at)}</small>
                        </article>
                      ))}
                    </div>
                  ) : (
                    <p className="analysis-empty">{t("worker.noActivity")}</p>
                  )}
                </section>
              </div>
            )}
            <div className="workers-filter-bar">
              <div className="workers-filter-tabs" role="tablist" aria-label={t("worker.filterStatus")}>
                {statusTabs.map((tab) => (
                  <button
                    key={tab.key}
                    type="button"
                    role="tab"
                    aria-selected={statusFilter === tab.key}
                    className={cn("workers-filter-tab", statusFilter === tab.key && "active", tab.tone)}
                    onClick={() => setStatusFilter(tab.key)}
                  >
                    <span>{tab.label}</span>
                    <strong>{tab.count ?? t("common.notCollected")}</strong>
                  </button>
                ))}
              </div>
              <div className="workers-filter-controls">
                <label className="workers-auto-refresh">
                  <span className={cn("workers-auto-indicator", autoRefresh && "on")} />
                  {t("worker.autoRefresh")}
                  <button
                    className={cn("switch compact-switch", autoRefresh && "on")}
                    type="button"
                    onClick={() => setAutoRefresh((current) => !current)}
                    aria-label={t(autoRefresh ? "worker.disableAutoRefresh" : "worker.enableAutoRefresh")}
                  >
                    <span />
                  </button>
                </label>
                <span className="workers-last-updated">
                  {lastUpdated ? formatTimeOfDay(lastUpdated) : t("dashboard.pendingUpdate")}
                </span>
                <div className="workers-view-toggle" role="tablist" aria-label={t("worker.layout")}>
                  <button
                    type="button"
                    role="tab"
                    aria-selected={viewMode === "grid"}
                    aria-label={t("worker.gridView")}
                    className={cn(viewMode === "grid" && "active")}
                    onClick={() => setViewMode("grid")}
                  >
                    <LayoutGrid size={16} />
                  </button>
                  <button
                    type="button"
                    role="tab"
                    aria-selected={viewMode === "list"}
                    aria-label={t("worker.listView")}
                    className={cn(viewMode === "list" && "active")}
                    onClick={() => setViewMode("list")}
                  >
                    <List size={16} />
                  </button>
                </div>
              </div>
            </div>
            {filteredWorkers.length === 0 ? (
              <EmptyState icon={Search} title={t("worker.noMatches")} subtitle={t("worker.noMatchesHelp")} />
            ) : (
              <div className={cn("workers-node-grid", viewMode === "list" && "list")}>
                {filteredWorkers.map((card) => {
                  const worker = card.worker;
                  const status = card.live;
                  const isExpanded = Boolean(expanded[worker.name]);
                  const actionLabel = !card.isManaged
                    ? t("worker.manage")
                    : worker.enabled === false ? t("worker.enable") : t("worker.disable");
                  return (
                    <article
                      className="worker-node-card"
                      key={worker.name}
                      onClick={() => setSelectedWorker(worker.name)}
                    >
                      <div className="worker-node-card-head">
                        <div className="worker-node-title">
                          <span className={cn("worker-node-dot", card.statusMeta.tone)} />
                          <div>
                            <div className="worker-node-title-row">
                              <h3>{worker.name}</h3>
                              {!card.isManaged && <span className="worker-node-discovered">{t("worker.unmanaged")}</span>}
                            </div>
                            <p>{card.worker.type} · {card.modelLabel}</p>
                          </div>
                        </div>
                        <Badge tone={card.statusMeta.tone}>{card.statusMeta.label}</Badge>
                      </div>
                      {status.current_task && <div className="worker-node-task">{status.current_task}</div>}
                      <div className="worker-node-meta">
                        <div>
                          <span>{t("worker.provider")}</span>
                          <strong>{worker.type}</strong>
                        </div>
                        <div>
                          <span>{t("worker.model")}</span>
                          <strong>{card.modelLabel}</strong>
                        </div>
                        <div>
                          <span>{t("worker.runtime")}</span>
                          <strong>{card.runtimeLabel}</strong>
                        </div>
                        <div>
                          <span>{t("worker.lastHeartbeat")}</span>
                          <strong>{card.heartbeatLabel}</strong>
                        </div>
                      </div>
                      <div className="worker-node-stats">
                        <div>
                          <span>{t("worker.taskCount")}</span>
                          <strong>{status.tasks_completed ?? 0}</strong>
                        </div>
                        <div>
                          <span>{t("worker.averageDuration")}</span>
                          <strong>{status.avg_duration_seconds ? `${status.avg_duration_seconds}s` : "-"}</strong>
                        </div>
                        <div>
                          <span>{t("worker.maxConcurrency")}</span>
                          <strong>{worker.max_running ?? 1}</strong>
                        </div>
                        <div>
                          <span>{t("worker.priority")}</span>
                          <strong>{worker.priority ?? 0}</strong>
                        </div>
                      </div>
                      <div className="worker-node-tags">
                        {card.taskTypes.map((taskType) => (
                          <span key={taskType}>{taskType}</span>
                        ))}
                      </div>
                      <div className="worker-node-actions" onClick={(event) => event.stopPropagation()}>
                        <button
                          className={cn("worker-node-toggle", worker.enabled === false || !card.isManaged ? "start" : "stop")}
                          type="button"
                          disabled={!config}
                          onClick={() => (card.isManaged ? setEnabled(worker, worker.enabled === false) : openEditorForWorker(worker))}
                        >
                          {worker.enabled === false || !card.isManaged ? <Play size={16} /> : <Pause size={16} />}
                          {actionLabel}
                        </button>
                        <button className="ghost-button compact" type="button" disabled={!config} onClick={() => testWorker(worker)}>
                          <Activity size={16} />
                          {t("worker.test")}
                        </button>
                        <button className="ghost-button compact" type="button" disabled={!config} onClick={() => openEditorForWorker(worker)}>
                          <Settings size={16} />
                          {t("worker.edit")}
                        </button>
                        <button className="ghost-button compact" type="button" onClick={() => toggleHistory(worker.name)} aria-expanded={isExpanded}>
                          <History size={16} />
                          {isExpanded ? t("worker.hideHistory") : t("worker.history")}
                        </button>
                        <button className="worker-node-menu" type="button" onClick={() => openEditorForWorker(worker)} aria-label={t("projects.moreActions")}>
                          <MoreVertical size={16} />
                        </button>
                      </div>
                      {isExpanded && (
                        <div className="history-list worker-node-history">
                          {(history[worker.name] || []).length === 0 ? (
                            <p>{t("worker.noHistory")}</p>
                          ) : (
                            history[worker.name].map((row, index) => (
                              <article key={`${row.started_at}-${index}`}>
                                <strong>{row.task_type}</strong>
                                <span>{row.description}</span>
                                <small>
                                  {row.project_name} · {formatDateTime(row.started_at)} · {outcomeLabel(t, row.outcome)}
                                </small>
                              </article>
                            ))
                          )}
                        </div>
                      )}
                    </article>
                  );
                })}
              </div>
            )}
          </>
        )}
        </section>
      </section>
      {editor && (
        <WorkerEditor
          worker={editor}
          onClose={() => setEditor(null)}
          onSave={saveEditor}
          onDelete={null}
        />
      )}
      {selectedWorker && (
        <WorkerSessionModal
          workerName={selectedWorker}
          onClose={() => setSelectedWorker(null)}
        />
      )}
    </>
  );
}

function WorkerSessionModal({
  projectId = null,
  executionId = null,
  executionKind = null,
  workerName = null,
  stepId = null,
  initialStatus = null,
  onClose,
}) {
  const { t } = useI18n();
  const [session, setSession] = useState(null);
  const [loadError, setLoadError] = useState("");
  const [paused, setPaused] = useState(false);
  const [viewMode, setViewMode] = useState("structured");
  const [rawJsonl, setRawJsonl] = useState(null);
  const [rawLoading, setRawLoading] = useState(false);
  const [rawError, setRawError] = useState("");
  const [expandAll, setExpandAll] = useState(false);
  const [expandedItems, setExpandedItems] = useState({});
  const [copiedKey, setCopiedKey] = useState(null);
  const [reloadNonce, setReloadNonce] = useState(0);
  const [checkedAt, setCheckedAt] = useState(null);
  const [snapshotAt, setSnapshotAt] = useState(Date.now());
  const [now, setNow] = useState(Date.now());
  const [following, setFollowing] = useState(true);
  const [newEventCount, setNewEventCount] = useState(0);
  const [progressChange, setProgressChange] = useState(null);
  const listRef = useRef(null);
  const followingRef = useRef(true);
  const eventIdsRef = useRef(new Set());
  const progressRef = useRef(null);
  const sessionRef = useRef(null);
  const lastFetchKeyRef = useRef(null);

  const resolvedProjectId = session?.project_id || projectId;
  const resolvedExecutionId = session?.execution_id || executionId;
  const resolvedKind = session?.execution_kind || executionKind;
  const resolvedWorker = session?.worker || workerName;
  const resolvedStepId = session?.step_id || stepId;
  const activePolling = isSessionActive(session, initialStatus);
  const endpointUrl = useMemo(
    () => sessionEndpointUrl({ projectId, executionId, workerName, stepId, executionKind, limit: 500 }),
    [projectId, executionId, workerName, stepId, executionKind],
  );
  const rawUrl = useMemo(
    () => sessionRawJsonlUrl({ projectId: resolvedProjectId, executionId: resolvedExecutionId, download: false }),
    [resolvedProjectId, resolvedExecutionId],
  );
  const downloadUrl = useMemo(
    () => sessionRawJsonlUrl({ projectId: resolvedProjectId, executionId: resolvedExecutionId, download: true }),
    [resolvedProjectId, resolvedExecutionId],
  );

  useEffect(() => {
    setSession(null);
    sessionRef.current = null;
    lastFetchKeyRef.current = null;
    setLoadError("");
    setPaused(false);
    setCheckedAt(null);
    setFollowing(true);
    followingRef.current = true;
    setRawJsonl(null);
    setRawError("");
    setViewMode("structured");
    setExpandAll(false);
    setExpandedItems({});
    setNewEventCount(0);
    setProgressChange(null);
    eventIdsRef.current = new Set();
    progressRef.current = null;
  }, [endpointUrl]);

  useEffect(() => {
    followingRef.current = following;
  }, [following]);

  useEffect(() => {
    if (!activePolling) return undefined;
    const tick = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(tick);
  }, [activePolling]);

  useEffect(() => {
    const fetchKey = `${endpointUrl}::${reloadNonce}`;
    if (paused && lastFetchKeyRef.current === fetchKey) {
      return undefined;
    }
    lastFetchKeyRef.current = fetchKey;

    let active = true;
    let timer = null;

    const loadSession = async () => {
      try {
        const data = await apiRequest(endpointUrl);
        if (!active) return;
        const incomingIds = new Set((data.events || []).map((event) => event.id));
        const additions = [...incomingIds].filter((id) => !eventIdsRef.current.has(id)).length;
        if (eventIdsRef.current.size && !followingRef.current && additions) {
          setNewEventCount((count) => count + additions);
        }
        eventIdsRef.current = incomingIds;
        if (data.progress?.observed_at !== progressRef.current?.observed_at) {
          setProgressChange(progressDelta(progressRef.current, data.progress));
          progressRef.current = data.progress;
        }
        sessionRef.current = data;
        setSession(data);
        setLoadError("");
        const fetchedAt = Date.now();
        setCheckedAt(fetchedAt);
        setSnapshotAt(fetchedAt);
        setNow(fetchedAt);
        if (active && !paused && isSessionActive(data, initialStatus)) {
          timer = window.setTimeout(loadSession, 2500);
        }
      } catch (error) {
        if (!active) return;
        setLoadError(error.message || "Unable to refresh session");
        const status = error?.status;
        const fatal = status === 401 || status === 403 || status === 404;
        if (!paused && !fatal && isSessionActive(sessionRef.current, initialStatus)) {
          timer = window.setTimeout(loadSession, 4000);
        }
      }
    };

    loadSession();
    return () => {
      active = false;
      if (timer) window.clearTimeout(timer);
    };
  }, [endpointUrl, paused, initialStatus, reloadNonce]);

  useEffect(() => {
    if (viewMode !== "raw" || !rawUrl || session?.has_session_file === false) return undefined;
    let active = true;
    setRawLoading(true);
    setRawError("");
    apiRequest(rawUrl)
      .then((text) => {
        if (active) setRawJsonl(typeof text === "string" ? text : JSON.stringify(text, null, 2));
      })
      .catch((error) => {
        if (active) setRawError(error.message || "Unable to load raw JSONL");
      })
      .finally(() => {
        if (active) setRawLoading(false);
      });
    return () => {
      active = false;
    };
  }, [viewMode, rawUrl, reloadNonce, session?.has_session_file]);

  const events = session?.events || [];
  const rows = useMemo(() => buildWorkerSessionRows(events), [events]);
  const lastEventId = events.at(-1)?.id;

  useLayoutEffect(() => {
    if (viewMode !== "structured") return;
    const list = listRef.current;
    if (!list || !followingRef.current) return;
    list.scrollTop = list.scrollHeight;
    setNewEventCount(0);
  }, [lastEventId, viewMode]);

  const deltaSeconds = activePolling ? Math.max(0, Math.floor((now - snapshotAt) / 1000)) : 0;
  const phaseAge = (session?.phase_age_seconds || 0) + deltaSeconds;
  const elapsed = session?.elapsed_seconds == null
    ? null
    : session.elapsed_seconds + deltaSeconds;
  const phase = sessionPhaseView(session, phaseAge);
  const progress = session?.progress;
  const action = session?.current_action;
  const initialError = !session && loadError;
  const refreshError = session && loadError;
  const missingSessionFile = Boolean(session && session.has_session_file === false && !activePolling);
  const waitingForSession = Boolean(session && session.has_session_file === false && activePolling);
  const sizeLabel = formatSessionBytes(session?.session_bytes);

  const isExpanded = (key) => (
    Object.hasOwn(expandedItems, key) ? Boolean(expandedItems[key]) : expandAll
  );
  const toggleExpanded = (key) => {
    setExpandedItems((current) => {
      const currentVal = Object.hasOwn(current, key) ? Boolean(current[key]) : expandAll;
      return { ...current, [key]: !currentVal };
    });
  };

  const copyVerbatim = async (key, text) => {
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      setCopiedKey(key);
      window.setTimeout(() => {
        setCopiedKey((current) => (current === key ? null : current));
      }, 1500);
    } catch {
      // Clipboard may be unavailable outside secure contexts.
    }
  };

  const handleDownloadJsonl = () => {
    if (!downloadUrl) return;
    const fallbackName = `${resolvedProjectId || "session"}-${resolvedExecutionId || "raw"}.jsonl`;
    downloadFromApi(downloadUrl, fallbackName).catch((error) => {
      setLoadError(error.message || "Unable to download JSONL");
    });
  };

  const handleScroll = () => {
    const list = listRef.current;
    if (!list) return;
    const nearBottom = list.scrollHeight - list.scrollTop - list.clientHeight <= 40;
    setFollowing(nearBottom);
    followingRef.current = nearBottom;
    if (nearBottom) setNewEventCount(0);
  };

  const jumpToLatest = () => {
    const list = listRef.current;
    setFollowing(true);
    followingRef.current = true;
    setNewEventCount(0);
    if (list) list.scrollTop = list.scrollHeight;
  };

  const titleLabel = resolvedKind
    ? `${resolvedKind === "decide" ? "Decide" : "Execute"}${resolvedStepId ? ` · ${resolvedStepId}` : ""}${resolvedWorker ? ` · ${resolvedWorker}` : ""}`
    : `${resolvedWorker || "Worker"} · Latest worker session`;

  const renderResult = (result, keyPrefix) => {
    if (!result) return <span className="ws-tool-pending">Awaiting result</span>;
    const duration = result.durationMs == null ? null : `${(result.durationMs / 1000).toFixed(1)}s`;
    const errorLabels = {
      blind_window: "killed at tool cap · no output (blind window)",
      noise: "auxiliary command failed (noise)",
      infra: "connection or target infrastructure error",
      bug: "actionable command error",
      nonzero_exit: "command exited non-zero",
    };
    const fullOutput = typeof result.full_text === "string" ? result.full_text : (result.tail || "");
    const hasMore = Boolean(result.truncated || (fullOutput && fullOutput !== result.tail));
    const outputKey = `${keyPrefix}-out`;
    const expanded = isExpanded(outputKey);
    const displayed = expanded && fullOutput ? fullOutput : (result.tail || fullOutput);
    return (
      <div className={cn("ws-result-summary", result.error_class && `error-${result.error_class}`)}>
        <div className="ws-result-meta">
          <span>{duration || "result"}</span>
          {result.error_class && result.error_class !== "none" && (
            <strong>{errorLabels[result.error_class] || result.error_class}</strong>
          )}
          {result.progress && (
            <span>{result.progress.done.toLocaleString()} / {result.progress.total.toLocaleString()} · {result.progress.rate_per_s.toLocaleString()}/s</span>
          )}
          {hasMore && (
            <button
              className="ws-inline-toggle"
              type="button"
              onClick={() => toggleExpanded(outputKey)}
            >
              {expanded ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
              {expanded ? t("session.hideFullOutput") : t("session.showFullOutput")}
              {" "}({(result.line_count || 0).toLocaleString()}L · {(result.total_chars || fullOutput.length).toLocaleString()}c)
            </button>
          )}
          {fullOutput && (
            <button
              className="ws-copy-btn"
              type="button"
              onClick={() => copyVerbatim(outputKey, fullOutput)}
            >
              {copiedKey === outputKey ? <Check size={12} /> : <Copy size={12} />}
              {copiedKey === outputKey ? t("session.copied") : t("session.copy")}
            </button>
          )}
        </div>
        {displayed && <pre className={cn(expanded && "ws-full-pre")}>{displayed}</pre>}
        {!expanded && result.truncated && (
          <small>··· {Math.max(0, result.total_chars - (result.tail || "").length).toLocaleString()} chars hidden ···</small>
        )}
        {expanded && result.full_text_truncated && (
          <small>{t("session.rawTruncatedHint")}</small>
        )}
      </div>
    );
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <section
        className="worker-session-modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby="worker-session-title"
        onClick={(event) => event.stopPropagation()}
      >
        <header className="ws-header">
          <div>
            <h3 id="worker-session-title">{titleLabel}</h3>
            <small title={session?.session_file || resolvedExecutionId || ""}>
              {session?.model || "Pi"}
              {session?.thinking_level ? ` · thinking: ${session.thinking_level}` : ""}
              {elapsed !== null ? ` · ${formatSessionDuration(elapsed)}` : ""}
              {session?.counters ? ` · ${session.counters.thinking_blocks} thinking · ${session.counters.tool_calls} tools` : ""}
              {session?.counters?.tool_errors ? ` · ${session.counters.tool_errors} err` : ""}
              {sizeLabel ? ` · ${sizeLabel}` : ""}
              {resolvedExecutionId ? ` · ${resolvedExecutionId.slice(0, 8)}` : ""}
            </small>
          </div>
          <button className="ghost-button compact" type="button" onClick={onClose}>
            <X size={16} /> {t("common.close")}
          </button>
        </header>

        {session && (
          <section className={cn("ws-current-action", phase.tone)} aria-label="Current worker action">
            <div className="ws-current-line">
              <span className="ws-phase-dot" aria-hidden="true" />
              <strong>{phase.label}</strong>
              {action?.tool && <b>{action.tool}</b>}
              <code>
                {action?.summary || (
                  !activePolling
                    ? t("session.completedStatic")
                    : session.phase === "idle"
                      ? "Session is idle"
                      : "Generating the next response"
                )}
              </code>
              {activePolling && (
                <span className="ws-action-age"><Clock size={13} /> {formatSessionDuration(phaseAge)}</span>
              )}
            </div>
            {progress && (
              <div className="ws-progress" aria-label={`${progress.percent}% complete`}>
                <div className="ws-progress-track"><span style={{ width: `${Math.min(100, Math.max(0, progress.percent))}%` }} /></div>
                <div className="ws-progress-stats">
                  <strong>{progress.percent.toFixed(1)}%</strong>
                  <span>{progress.done.toLocaleString()} / {progress.total.toLocaleString()}</span>
                  <span>{progress.rate_per_s.toLocaleString()}/s</span>
                  <span>ETA {formatSessionDuration(progress.eta_seconds)}</span>
                  {progressChange?.status === "advancing" && <span className="advancing">▲ +{progressChange.delta.toLocaleString()}</span>}
                  {progressChange?.status === "unchanged" && <span className="unchanged">▬ no change</span>}
                  {progressChange?.status === "reset" && <span className="reset">↻ counter reset</span>}
                </div>
              </div>
            )}
          </section>
        )}

        <div className="ws-toolbar">
          <div className="ws-toolbar-group">
            {rawUrl && (
              <div className="ws-view-tabs" role="tablist">
                <button
                  className={cn("ws-tab-btn", viewMode === "structured" && "active")}
                  type="button"
                  role="tab"
                  aria-selected={viewMode === "structured"}
                  onClick={() => setViewMode("structured")}
                >
                  {t("session.timeline")}
                </button>
                <button
                  className={cn("ws-tab-btn", viewMode === "raw" && "active")}
                  type="button"
                  role="tab"
                  aria-selected={viewMode === "raw"}
                  disabled={session?.has_session_file === false}
                  onClick={() => setViewMode("raw")}
                >
                  {t("session.rawJsonl")}
                </button>
              </div>
            )}
            {viewMode === "structured" && rows.length > 0 && (
              <button
                className="ws-pause"
                type="button"
                onClick={() => {
                  setExpandAll((value) => !value);
                  setExpandedItems({});
                }}
              >
                {expandAll ? t("session.collapseAll") : t("session.expandAll")}
              </button>
            )}
            <div role="status" className="ws-toolbar-status">
              {refreshError && checkedAt ? `Refresh failed · ${formatSessionClock(new Date(checkedAt).toISOString())}` : null}
              {!refreshError && session?.warning ? session.warning : null}
            </div>
          </div>
          <div className="ws-toolbar-group">
            {downloadUrl && session?.has_session_file !== false && (
              <button className="ws-pause" type="button" onClick={handleDownloadJsonl}>
                <Download size={13} />
                {t("session.downloadJsonl")}
              </button>
            )}
            <button
              className="ws-pause"
              type="button"
              onClick={() => setReloadNonce((n) => n + 1)}
            >
              <RefreshCw size={13} />
              {t("session.refresh")}
            </button>
            {activePolling && (
              <button className="ws-pause" type="button" onClick={() => setPaused((value) => !value)}>
                {paused ? <Play size={13} /> : <Pause size={13} />}
                {paused ? t("session.resumeUpdates") : t("session.pauseUpdates")}
              </button>
            )}
          </div>
        </div>

        <div className="session-events" ref={listRef} onScroll={handleScroll}>
          {viewMode === "raw" ? (
            rawLoading && rawJsonl === null ? (
              <div className="worker-session-state"><Loader2 className="spin" size={18} /> {t("session.loadingRaw")}</div>
            ) : rawError ? (
              <div className="worker-session-state error">{rawError}</div>
            ) : (
              <div className="ws-raw-wrap">
                <div className="ws-raw-meta">
                  <span>{session?.session_file || "session.jsonl"} · {(rawJsonl || "").split("\n").filter(Boolean).length.toLocaleString()} lines</span>
                  <button
                    className="ws-copy-btn"
                    type="button"
                    onClick={() => copyVerbatim("raw-jsonl", rawJsonl || "")}
                  >
                    {copiedKey === "raw-jsonl" ? <Check size={12} /> : <Copy size={12} />}
                    {copiedKey === "raw-jsonl" ? t("session.copied") : t("session.copy")}
                  </button>
                </div>
                <pre className="ws-raw-jsonl">{rawJsonl || ""}</pre>
              </div>
            )
          ) : !session && !initialError ? (
            <div className="worker-session-state"><Loader2 className="spin" size={18} /> Loading session…</div>
          ) : initialError ? (
            <div className="worker-session-state error">{initialError}</div>
          ) : waitingForSession ? (
            <div className="worker-session-state"><Loader2 className="spin" size={16} /> {t("session.waitingForEvents")}</div>
          ) : missingSessionFile ? (
            <div className="worker-session-state">{t("session.noSessionFile")}</div>
          ) : session?.error && rows.length === 0 ? (
            <div className="worker-session-state">{session.error}</div>
          ) : rows.length === 0 ? (
            <div className="worker-session-state">No session events.</div>
          ) : rows.map((row) => {
            const timestamp = row.latestTimestamp || row.timestamp;
            if (row.kind === "tool_pair") {
              const argsText = formatToolArguments(row.call?.arguments);
              const showArgsToggle = Boolean(argsText && (argsText.includes("\n") || argsText.length > (row.command || "").length + 4));
              const argsKey = `${row.id}-args`;
              const argsOpen = isExpanded(argsKey);
              return (
                <article key={row.id} className="session-event ws-tool-pair">
                  <time dateTime={timestamp || undefined}>{formatSessionClock(timestamp)}</time>
                  <span className="ws-kind-icon" title="Tool call"><Terminal size={14} /></span>
                  <div className="ws-event-body">
                    <div className="ws-tool-command">
                      <strong>{row.call.toolName}</strong><code>{row.command || "(no arguments)"}</code>
                      {row.count > 1 && <span>×{row.count} · latest {formatSessionClock(row.latestTimestamp)}</span>}
                      {showArgsToggle && (
                        <button
                          className="ws-inline-toggle"
                          type="button"
                          onClick={() => toggleExpanded(argsKey)}
                        >
                          {argsOpen ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
                          {argsOpen ? t("session.hideFullArgs") : t("session.showFullArgs")}
                        </button>
                      )}
                    </div>
                    {argsOpen && (
                      <pre className="ws-args-pre">{argsText}</pre>
                    )}
                    <div className="ws-result-line"><CornerDownRight size={13} />{renderResult(row.result, row.id)}</div>
                  </div>
                </article>
              );
            }
            if (row.kind === "task_prompt") {
              const promptBody = row.full_text || row.text || "";
              const promptOpen = isExpanded(row.id);
              return (
                <article key={row.id} className="session-event task-prompt">
                  <time dateTime={timestamp || undefined}>{formatSessionClock(timestamp)}</time>
                  <span className="ws-kind-icon"><FileText size={14} /></span>
                  <details
                    className="ws-event-body"
                    open={promptOpen}
                    onToggle={(event) => {
                      const nextOpen = event.currentTarget.open;
                      if (nextOpen !== promptOpen) {
                        setExpandedItems((current) => ({ ...current, [row.id]: nextOpen }));
                      }
                    }}
                  >
                    <summary>task prompt · {((row.total_chars || promptBody.length) / 1000).toFixed(1)} KB</summary>
                    <div className="ws-prose">{promptBody}</div>
                    {row.full_text_truncated && <small>{t("session.rawTruncatedHint")}</small>}
                  </details>
                </article>
              );
            }
            if (row.kind === "tool_result" || row.kind === "error") {
              return (
                <article key={row.id} className={cn("session-event", row.kind)}>
                  <time dateTime={timestamp || undefined}>{formatSessionClock(timestamp)}</time>
                  <span className="ws-kind-icon">{row.kind === "error" ? <AlertTriangle size={14} /> : <CornerDownRight size={14} />}</span>
                  <div className="ws-event-body">{renderResult(row, row.id)}</div>
                </article>
              );
            }
            const isThinking = row.kind === "thinking";
            const fullBody = typeof row.full_text === "string" && row.full_text.length > 0 ? row.full_text : (row.text || "");
            const expandable = Boolean(row.truncated && fullBody.length > (row.text || "").length);
            const expanded = isExpanded(row.id);
            let displayBody = row.kind === "session_start"
              ? `Session started in ${row.cwd || "unknown directory"}`
              : (expanded ? fullBody : (row.text || fullBody));
            if (row.kind === "final_answer") {
              try {
                displayBody = JSON.stringify(JSON.parse(fullBody), null, 2);
              } catch {
                displayBody = fullBody;
              }
            }
            return (
              <article key={row.id} className={cn("session-event", row.kind)}>
                <time dateTime={timestamp || undefined}>{formatSessionClock(timestamp)}</time>
                <span className="ws-kind-icon">{isThinking ? <Brain size={14} /> : <Bot size={14} />}</span>
                <div className="ws-event-body ws-prose">
                  {row.kind === "final_answer" ? (
                    <>
                      <div className="ws-result-meta">
                        <strong>Final Output</strong>
                        <button
                          className="ws-copy-btn"
                          type="button"
                          onClick={() => copyVerbatim(row.id, fullBody)}
                        >
                          {copiedKey === row.id ? <Check size={12} /> : <Copy size={12} />}
                          {copiedKey === row.id ? t("session.copied") : t("session.copy")}
                        </button>
                      </div>
                      <pre className="ws-full-pre">{displayBody}</pre>
                      {row.full_text_truncated && (
                        <small>{t("session.rawTruncatedHint")}</small>
                      )}
                    </>
                  ) : (
                    <>
                      {displayBody}
                      {expandable && (
                        <div className="ws-inline-actions">
                          <button
                            className="ws-inline-toggle"
                            type="button"
                            onClick={() => toggleExpanded(row.id)}
                          >
                            {expanded ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
                            {isThinking
                              ? (expanded ? t("session.hideFullThinking") : t("session.showFullThinking"))
                              : (expanded ? t("session.hideFullText") : t("session.showFullText"))}
                            {" "}({(row.total_chars || fullBody.length).toLocaleString()} chars)
                          </button>
                          <button
                            className="ws-copy-btn"
                            type="button"
                            onClick={() => copyVerbatim(row.id, fullBody)}
                          >
                            {copiedKey === row.id ? <Check size={12} /> : <Copy size={12} />}
                            {copiedKey === row.id ? t("session.copied") : t("session.copy")}
                          </button>
                        </div>
                      )}
                      {expanded && row.full_text_truncated && (
                        <small>{t("session.rawTruncatedHint")}</small>
                      )}
                    </>
                  )}
                </div>
              </article>
            );
          })}
          {viewMode === "structured" && !following && (
            <button className="ws-jump-latest" type="button" onClick={jumpToLatest}>
              {newEventCount || ""} new events ↓
            </button>
          )}
        </div>
      </section>
    </div>
  );
}

function WorkerOverviewCard({ tone, label, value, subtitle }) {
  return (
    <article className={cn("worker-overview-card", tone)}>
      <span className="worker-overview-ring" />
      <div>
        <strong>{label}</strong>
        <b>{value}</b>
        <small>{subtitle}</small>
      </div>
    </article>
  );
}

function workerRuntimeLabel(worker) {
  if (worker.type === "pi") return "local";
  if (worker.type === "mock") return "mock";
  return "cloud";
}

function workerDraftFromStatus(worker, existingWorkers) {
  return {
    ...defaultWorkerDraft(existingWorkers),
    ...worker,
    enabled: worker.enabled !== false,
    task_types: worker.task_types?.length ? worker.task_types : [...TASK_TYPES],
    max_running: worker.max_running ?? 1,
    priority: worker.priority ?? 0,
    pi_execute_backend: worker.pi_execute_backend || "cli",
    env: { ...(worker.env || {}) },
    secret_env_keys: worker.secret_env_keys || [],
  };
}

function defaultWorkerDraft(existingWorkers) {
  let index = 1;
  const names = new Set(existingWorkers.map((worker) => worker.name));
  while (names.has(`worker_local_${index}`)) index += 1;
  return {
    name: `worker_local_${index}`,
    type: "pi",
    enabled: true,
    task_types: [...TASK_TYPES],
    max_running: 1,
    priority: 0,
    pi_execute_backend: "cli",
    env: {
      PI_MODEL: "",
      PI_BASE_URL: "",
      PI_API_KEY: "",
      PI_PROVIDER_API: "openai-completions",
    },
    secret_env_keys: ["PI_API_KEY"],
  };
}

function normalizeWorkerForSave(worker) {
  return {
    name: worker.name.trim(),
    type: worker.type,
    enabled: worker.enabled !== false,
    task_types: worker.task_types?.length ? worker.task_types : [...TASK_TYPES],
    max_running: Number(worker.max_running) || 1,
    priority: Number(worker.priority) || 0,
    pi_execute_backend: worker.type === "pi" ? (worker.pi_execute_backend || "cli") : "cli",
    env: Object.fromEntries(Object.entries(worker.env || {}).map(([key, value]) => [key, String(value ?? "")])),
    secret_env_keys: worker.secret_env_keys || [],
  };
}

const WORKER_PRESETS = [
  {
    id: "pi-openai-chat",
    label: "Pi · OpenAI Chat",
    type: "pi",
    env: {
      PI_MODEL: "deepseekv4",
      PI_BASE_URL: "http://10.2.8.77:3000/v1",
      PI_API_KEY: "",
      PI_PROVIDER_API: "openai-completions",
    },
  },
  {
    id: "claude-code",
    label: "Claude Code · Anthropic",
    type: "claudecode",
    env: {
      ANTHROPIC_MODEL: "claude-3-5-sonnet-latest",
      ANTHROPIC_BASE_URL: "https://api.anthropic.com",
      ANTHROPIC_AUTH_TOKEN: "",
    },
  },
  {
    id: "codex",
    label: "Codex · Responses API",
    type: "codex",
    env: {
      CODEX_MODEL: "gpt-5",
      CODEX_BASE_URL: "https://api.openai.com/v1",
      OPENAI_API_KEY: "",
    },
  },
  {
    id: "mock",
    label: "Mock",
    type: "mock",
    env: {},
  },
];

function WorkerEditor({ worker, onClose, onSave, onDelete }) {
  const { t } = useI18n();
  const [draft, setDraft] = useState(() => JSON.parse(JSON.stringify(worker)));
  const [saving, setSaving] = useState(false);
  const envKeys = useMemo(
    () => workerEnvKeys(draft.type, draft.pi_execute_backend),
    [draft.type, draft.pi_execute_backend],
  );
  const piSdk = draft.type === "pi" && draft.pi_execute_backend === "sdk";

  const applyPreset = (presetId) => {
    const preset = WORKER_PRESETS.find((item) => item.id === presetId);
    if (!preset) return;
    setDraft((prev) => ({
      ...prev,
      type: preset.type,
      pi_execute_backend: "cli",
      env: { ...preset.env },
      secret_env_keys: Object.keys(preset.env).filter((key) => /KEY|TOKEN|SECRET/i.test(key)),
    }));
  };

  const submit = async (event) => {
    event.preventDefault();
    setSaving(true);
    try {
      await onSave(draft);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal title={t("worker.editorTitle")} subtitle={t("worker.editorSubtitle")} onClose={onClose} wide>
      <form className="stack-form modal-body" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <div className="two-col tight">
          <label>
            <span>{t("worker.preset")}</span>
            <select defaultValue="" disabled onChange={(event) => applyPreset(event.target.value)}>
              <option value="" disabled>
                {t("worker.choosePreset")}
              </option>
              {availableWorkerPresets(draft, WORKER_PRESETS).map((preset) => (
                <option key={preset.id} value={preset.id}>
                  {preset.label}
                </option>
              ))}
            </select>
          </label>
          <label className="switch-line">
            <span>{t("worker.enabledField")}</span>
            <button
              className={cn("switch", draft.enabled !== false && "on")}
              type="button"
              aria-label={t("worker.enabledField")}
              aria-pressed={draft.enabled !== false}
              onClick={() => setDraft({ ...draft, enabled: draft.enabled === false })}
            >
              <span />
            </button>
          </label>
        </div>
        <div className="two-col tight">
          <label>
            <span>{t("worker.name")}</span>
            <input value={draft.name} disabled onChange={(event) => setDraft({ ...draft, name: event.target.value })} required />
          </label>
          <label>
            <span>{t("worker.type")}</span>
            <select
              value={draft.type}
              disabled
              onChange={(event) => {
                const type = event.target.value;
                setDraft({ ...draft, type, pi_execute_backend: "cli", env: defaultEnvForType(type), secret_env_keys: workerEnvKeys(type, "cli").filter((key) => /KEY|TOKEN|SECRET/i.test(key)) });
              }}
            >
              <option value="pi">Pi</option>
              <option value="claudecode">Claude Code</option>
              <option value="codex">Codex</option>
              <option value="mock">{t("worker.mockOption")}</option>
            </select>
          </label>
        </div>
        {draft.type === "pi" && (
          <label>
            <span>{t("worker.executeBackend")}</span>
            <select
              value={draft.pi_execute_backend || "cli"}
              disabled
              onChange={(event) => {
                setDraft(workerDraftForPiBackend(draft, event.target.value));
              }}
            >
              <option value="cli">CLI</option>
              <option value="sdk">{t("worker.sdkOption")}</option>
            </select>
          </label>
        )}
        <div className="three-col">
          <label>
            <span>{t("worker.maxConcurrency")}</span>
            <input
              type="number"
              min="1"
              value={draft.max_running}
              onChange={(event) => setDraft({ ...draft, max_running: event.target.value })}
            />
          </label>
          <label>
            <span>{t("worker.priority")}</span>
            <input
              type="number"
              min="0"
              value={draft.priority}
              onChange={(event) => setDraft({ ...draft, priority: event.target.value })}
            />
          </label>
          <label>
            <span>{t("worker.taskTypes")}</span>
            <div className="checkbox-row">
              {TASK_TYPES.filter((type) => !piSdk || type === "execute").map((type) => (
                <label key={type}>
                  <input
                    type="checkbox"
                    checked={draft.task_types?.includes(type)}
                    disabled={piSdk}
                    onChange={(event) => {
                      const next = event.target.checked
                        ? [...(draft.task_types || []), type]
                        : (draft.task_types || []).filter((item) => item !== type);
                      setDraft({ ...draft, task_types: next });
                    }}
                  />
                  {type === "execute" ? "Execute" : type === "decide" ? "Decide" : type}
                </label>
              ))}
            </div>
            {piSdk && <small className="field-hint">{t("worker.sdkHelp")}</small>}
          </label>
        </div>
        <div className="env-grid">
          {envKeys.map((key) => {
            const secret = /KEY|TOKEN|SECRET/i.test(key);
            return (
              <label key={key}>
                <span>{key}</span>
                <input
                  type={secret ? "password" : "text"}
                  value={draft.env?.[key] ?? ""}
                  disabled
                  placeholder={secret ? SECRET_MASK : ""}
                  onChange={(event) =>
                    setDraft({
                      ...draft,
                      env: { ...(draft.env || {}), [key]: event.target.value },
                      secret_env_keys: secret
                        ? Array.from(new Set([...(draft.secret_env_keys || []), key]))
                        : draft.secret_env_keys || [],
                    })
                  }
                  required={draft.type !== "mock" && key !== "PI_MODEL_CONTEXT_WINDOW"}
                />
              </label>
            );
          })}
        </div>
        <div className="modal-footer split">
          <div>
            {onDelete && (
              <button className="ghost-button danger" type="button" onClick={onDelete}>
                <Trash2 size={16} />
                {t("worker.deleteTitle")}
              </button>
            )}
          </div>
          <div className="button-row">
            <button className="ghost-button" type="button" onClick={onClose}>
              {t("common.cancel")}
            </button>
            <button className="primary-button compact" type="submit" disabled={saving}>
              {saving ? <Loader2 className="spin" size={18} /> : <Save size={18} />}
              {t("worker.save")}
            </button>
          </div>
        </div>
      </form>
    </Modal>
  );
}

function workerEnvKeys(type, piExecuteBackend = "cli") {
  if (type === "claudecode") return ["ANTHROPIC_MODEL", "ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN"];
  if (type === "codex") return ["CODEX_MODEL", "CODEX_BASE_URL", "OPENAI_API_KEY"];
  if (type === "pi" && piExecuteBackend === "sdk") return ["PI_PROVIDER", "PI_MODEL", "PI_API_KEY"];
  if (type === "pi") return ["PI_MODEL", "PI_BASE_URL", "PI_API_KEY", "PI_PROVIDER_API", "PI_MODEL_CONTEXT_WINDOW"];
  return [];
}

function defaultEnvForType(type) {
  const preset = WORKER_PRESETS.find((item) => item.type === type);
  return { ...(preset?.env || {}) };
}

function TemplatesPage({ runAction, setToast, confirmAction }) {
  const { t } = useI18n();
  const [templates, setTemplates] = useState([]);
  const [loading, setLoading] = useState(true);
  const [newTemplate, setNewTemplate] = useState(false);
  const [projectTemplate, setProjectTemplate] = useState(null);
  const [category, setCategory] = useState("all");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      setTemplates(await apiRequest("/api/templates"));
    } catch (error) {
      setToast(pageLoadErrorDescriptor(error, "templates.loadFailed"));
    } finally {
      setLoading(false);
    }
  }, [setToast]);

  useEffect(() => {
    load();
  }, [load]);

  const deleteTemplate = async (template) => {
    const ok = await confirmAction(templateDeleteConfirmation(template));
    if (!ok) return;
    await runAction({ messageKey: "templates.deleted" }, () =>
      apiRequest(`/api/templates/${template.id}`, { method: "DELETE" }),
    );
    await load();
  };

  const categoryCounts = useMemo(() => {
    const counts = {};
    for (const template of templates) {
      const key = templateCategory(template);
      counts[key] = (counts[key] || 0) + 1;
    }
    return counts;
  }, [templates]);

  const visibleTemplates = useMemo(
    () => (category === "all" ? templates : templates.filter((template) => templateCategory(template) === category)),
    [templates, category],
  );

  return (
    <>
      <PageHeader
        icon={FileText}
        title={t("templates.title")}
        subtitle={t("templates.subtitle")}
        actions={
          <>
            <button className="primary-outline" type="button" onClick={() => setNewTemplate(true)}>
              <Plus size={18} />
              {t("templates.new")}
            </button>
            <button className="ghost-button" type="button" onClick={load}>
              <RefreshCw size={18} />
              {t("common.refresh")}
            </button>
          </>
        }
      />
      <section className="content-wrap">
        <div className="template-tabs" role="tablist" aria-label={t("templates.categoryFilter")}>
          {Object.entries(TEMPLATE_CATEGORIES).map(([key, { labelKey }]) => {
            const count = key === "all" ? templates.length : categoryCounts[key] || 0;
            return (
              <button
                key={key}
                type="button"
                role="tab"
                aria-selected={category === key}
                className={cn("template-tab", category === key && "active")}
                onClick={() => setCategory(key)}
              >
                {t(labelKey)}
                <span className="template-tab-count">{count}</span>
              </button>
            );
          })}
        </div>
        {loading ? (
          <EmptyState icon={Loader2} title={t("templates.loading")} />
        ) : visibleTemplates.length === 0 ? (
          <EmptyState
            icon={FileText}
            title={t("templates.empty")}
            subtitle={t("templates.emptyHelp")}
            action={
              <button className="primary-button compact" type="button" onClick={() => setNewTemplate(true)}>
                <Plus size={16} />
                {t("templates.new")}
              </button>
            }
          />
        ) : (
          <div className="template-grid">
            {visibleTemplates.map((template) => {
              const { labelKey, tone } = TEMPLATE_CATEGORIES[templateCategory(template)];
              const hintCount = template.hints?.length || 0;
              return (
                <article className="template-card" key={template.id}>
                  <header>
                    <span className="template-icon">
                      <FileText size={20} />
                    </span>
                    <div className="template-heading">
                      <h3>{template.title}</h3>
                      <div className="template-badges">
                        <Badge tone={tone}>{t(labelKey)}</Badge>
                        <Badge tone={template.is_builtin ? "info" : "success"}>
                          {template.is_builtin ? t("templates.builtin") : t("templates.custom")}
                        </Badge>
                      </div>
                    </div>
                  </header>
                  <p className="template-description">{template.goal}</p>
                  <div className="template-section">
                    <span>{t("templates.origin")}</span>
                    <p>{template.origin}</p>
                  </div>
                  <div className="template-foot">
                    <span className="template-meta">
                      <Sparkles size={14} />
                      {hintCount ? t("templates.hintCount", { count: hintCount }) : t("templates.noHints")}
                    </span>
                    <div className="card-actions">
                      <button
                        className="primary-outline compact"
                        type="button"
                        aria-label={t("templates.useNamed", { title: template.title })}
                        onClick={() => setProjectTemplate(template)}
                      >
                        <Plus size={16} />
                        {t("templates.use")}
                      </button>
                      {!template.is_builtin && (
                        <button
                          className="ghost-button compact danger"
                          type="button"
                          aria-label={t("templates.deleteNamed", { title: template.title })}
                          onClick={() => deleteTemplate(template)}
                        >
                          <Trash2 size={16} />
                          {t("templates.delete")}
                        </button>
                      )}
                    </div>
                  </div>
                </article>
              );
            })}
          </div>
        )}
      </section>
      {newTemplate && (
        <TemplateEditor
          onClose={() => setNewTemplate(false)}
          onSave={async (form) => {
            const request = buildTemplateCreateRequest(form);
            await runAction({ messageKey: "templates.created" }, () => apiRequest(request.path, request.options));
            setNewTemplate(false);
            await load();
          }}
        />
      )}
      {projectTemplate && (
        <NewProjectModal
          initial={projectTemplate}
          runAction={runAction}
          onClose={() => setProjectTemplate(null)}
          onCreated={(projectId) => {
            setProjectTemplate(null);
            go(`#/projects/${projectId}`);
          }}
        />
      )}
    </>
  );
}

function TemplateEditor({ onClose, onSave }) {
  const { t } = useI18n();
  const [form, setForm] = useState({ title: "", origin: "", goal: "", hints: "" });
  const [saving, setSaving] = useState(false);
  const submit = async (event) => {
    event.preventDefault();
    setSaving(true);
    try {
      await onSave(form);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal title={t("templates.editorTitle")} onClose={onClose} wide>
      <form className="stack-form modal-body template-editor" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <label>
          <span>{t("templates.name")}</span>
          <input value={form.title} onChange={(event) => setForm({ ...form, title: event.target.value })} required />
        </label>
        <div className="two-col">
          <label>
            <span>{t("templates.origin")}</span>
            <textarea rows={6} value={form.origin} onChange={(event) => setForm({ ...form, origin: event.target.value })} required />
          </label>
          <label>
            <span>{t("templates.goal")}</span>
            <textarea rows={6} value={form.goal} onChange={(event) => setForm({ ...form, goal: event.target.value })} required />
          </label>
        </div>
        <label>
          <span>{t("templates.hints")}</span>
          <textarea rows={4} value={form.hints} onChange={(event) => setForm({ ...form, hints: event.target.value })} />
        </label>
        <div className="modal-footer">
          <button className="ghost-button" type="button" onClick={onClose}>
            {t("common.cancel")}
          </button>
          <button className="primary-button compact" type="submit" disabled={saving}>
            {saving ? <Loader2 className="spin" size={18} /> : <Save size={18} />}
            {saving ? t("templates.saving") : t("templates.save")}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function PasswordModal({ onClose, runAction }) {
  const { t } = useI18n();
  const [form, setForm] = useState({ current_password: "", new_password: "", confirm_password: "" });
  const [show, setShow] = useState({ current: false, next: false });
  const [saving, setSaving] = useState(false);

  const rules = [
    { key: "len", label: t("password.ruleLength"), ok: isValidPasswordLength(form.new_password) },
    { key: "case", label: t("password.ruleCase"), ok: /[a-z]/.test(form.new_password) && /[A-Z]/.test(form.new_password) },
    { key: "num", label: t("password.ruleNumber"), ok: /\d/.test(form.new_password) },
    { key: "sym", label: t("password.ruleSymbol"), ok: /[^A-Za-z0-9]/.test(form.new_password) },
  ];
  const allOk = rules.every((rule) => rule.ok);
  const matched = form.confirm_password.length > 0 && form.new_password === form.confirm_password;
  const canSubmit = !!form.current_password && allOk && matched && !saving;

  const submit = async (event) => {
    event.preventDefault();
    if (!canSubmit) return;
    setSaving(true);
    try {
      const request = buildPasswordUpdateRequest(form);
      await runAction({ messageKey: "password.changed" }, () => apiRequest(request.path, request.options));
      onClose();
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal
      title={t("password.title")}
      subtitle={t("password.subtitle")}
      onClose={onClose}
      className="password-modal"
      backdropClassName="password-modal-backdrop"
    >
      <form className="stack-form modal-body password-form" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
        <label>
          <span>{t("password.current")}</span>
          <div className="input-affix">
            <KeyRound size={16} className="affix-icon" />
            <input
              type={show.current ? "text" : "password"}
              value={form.current_password}
              onChange={(event) => setForm({ ...form, current_password: event.target.value })}
              placeholder={t("password.currentPlaceholder")}
              autoComplete="current-password"
              required
            />
            <button
              type="button"
              className="affix-toggle"
              onClick={() => setShow({ ...show, current: !show.current })}
              aria-label={show.current ? t("password.hide") : t("password.show")}
            >
              {show.current ? <EyeOff size={16} /> : <Eye size={16} />}
            </button>
          </div>
        </label>
        <label>
          <span>{t("password.new")}</span>
          <div className="input-affix">
            <Lock size={16} className="affix-icon" />
            <input
              type={show.next ? "text" : "password"}
              value={form.new_password}
              onChange={(event) => setForm({ ...form, new_password: event.target.value })}
              placeholder={t("password.newPlaceholder")}
              autoComplete="new-password"
              required
            />
            <button
              type="button"
              className="affix-toggle"
              onClick={() => setShow({ ...show, next: !show.next })}
              aria-label={show.next ? t("password.hide") : t("password.show")}
            >
              {show.next ? <EyeOff size={16} /> : <Eye size={16} />}
            </button>
          </div>
        </label>
        <label>
          <span>{t("password.confirm")}</span>
          <div className="input-affix">
            <Lock size={16} className="affix-icon" />
            <input
              type={show.next ? "text" : "password"}
              value={form.confirm_password}
              onChange={(event) => setForm({ ...form, confirm_password: event.target.value })}
              placeholder={t("password.confirmPlaceholder")}
              autoComplete="new-password"
              required
            />
          </div>
          {form.confirm_password.length > 0 && !matched && (
            <small className="field-hint danger" role="alert">{t("password.mismatch")}</small>
          )}
        </label>
        <ul className="password-rules">
          {rules.map((rule) => (
            <li key={rule.key} className={cn(rule.ok && "ok")}>
              {rule.ok ? <CheckCircle2 size={14} /> : <Circle size={14} />}
              {rule.label}
            </li>
          ))}
        </ul>
        <div className="modal-footer">
          <button className="ghost-button" type="button" onClick={onClose}>
            {t("common.cancel")}
          </button>
          <button className="primary-button compact" type="submit" disabled={!canSubmit}>
            {saving ? <Loader2 className="spin" size={18} /> : <Save size={18} />}
            {saving ? t("password.saving") : t("password.save")}
          </button>
        </div>
      </form>
    </Modal>
  );
}

function SettingsModal({ onClose, runAction }) {
  const { formatDateTime, locale, setLocale, t } = useI18n();
  const [settings, setSettings] = useState(null);
  const [health, setHealth] = useState(null);
  const [healthLoading, setHealthLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [cleaning, setCleaning] = useState(false);

  useEffect(() => {
    apiRequest("/settings").then(setSettings).catch(() => setSettings(SETTINGS_FALLBACK));
  }, []);

  const loadHealth = useCallback(async () => {
    setHealthLoading(true);
    try {
      setHealth(await apiRequest("/settings/health"));
    } catch {
      setHealth(null);
    } finally {
      setHealthLoading(false);
    }
  }, []);

  useEffect(() => {
    loadHealth();
  }, [loadHealth]);

  const submit = async (event) => {
    event.preventDefault();
    setSaving(true);
    try {
      const request = buildSettingsUpdateRequest(settings);
      await runAction({ messageKey: "settings.saved" }, () => apiRequest(request.path, request.options));
      await loadHealth();
    } finally {
      setSaving(false);
    }
  };

  const runCleanup = async () => {
    setCleaning(true);
    try {
      const request = buildSettingsCleanupRequest();
      await runAction({ messageKey: "settings.cleanupCompleted" }, () => apiRequest(request.path, request.options));
      await loadHealth();
    } finally {
      setCleaning(false);
    }
  };

  const setNumber = (key, value) => {
    setSettings((current) => ({ ...current, [key]: Number(value) }));
  };

  const healthTone = (status) => {
    if (status === "error") return "danger";
    if (status === "warning") return "high";
    return status === "normal" || status === "ok" ? "success" : "muted";
  };
  const healthLabel = (status) => localizedHealthLabel(t, status);

  return (
    <Modal
      title={t("settings.title")}
      subtitle={t("settings.subtitle")}
      onClose={onClose}
      wide
      className="settings-modal"
      backdropClassName="settings-modal-backdrop"
    >
      {!settings ? (
        <EmptyState icon={Loader2} title={t("settings.loading")} />
      ) : (
        <form className="stack-form modal-body settings-shell" onSubmit={submit} onKeyDown={preventComposedEnterSubmit}>
          <section className="settings-section">
            <div className="settings-section-head">
              <div>
                <h3>{t("settings.languageTitle")}</h3>
                <p>{t("settings.languageHelp")}</p>
              </div>
              <label>
                <span>{t("locale.label")}</span>
                <select value={locale} onChange={(event) => setLocale(event.target.value)}>
                  {SUPPORTED_LOCALES.map((value) => (
                    <option key={value} value={value}>
                      {value === "ko-KR" ? t("locale.koreanName") : t("locale.englishName")}
                    </option>
                  ))}
                </select>
              </label>
            </div>
          </section>

          <section className="settings-section">
            <div className="settings-section-head">
              <div>
                <h3>{t("settings.runtimeTitle")}</h3>
                <p>{t("settings.runtimeHelp")}</p>
              </div>
              <Badge tone="info">{t("settings.scheduling")}</Badge>
            </div>
            <div className="two-col">
              <label>
                <span>{t("settings.stepTimeout")}</span>
                <input type="number" min="5" value={settings.step_timeout} onChange={(event) => setNumber("step_timeout", event.target.value)} />
                <small className="field-hint">{t("settings.stepTimeoutHelp")}</small>
              </label>
              <label>
                <span>{t("settings.decideTimeout")}</span>
                <input type="number" min="5" value={settings.decide_timeout} onChange={(event) => setNumber("decide_timeout", event.target.value)} />
                <small className="field-hint">{t("settings.decideTimeoutHelp")}</small>
              </label>
            </div>
            <div className="two-col">
              <label>
                <span>{t("settings.workerUnhealthyCooldown")}</span>
                <input
                  type="number"
                  min="1"
                  value={settings.worker_unhealthy_retry_after_seconds}
                  onChange={(event) => setNumber("worker_unhealthy_retry_after_seconds", event.target.value)}
                />
                <small className="field-hint">{t("settings.workerUnhealthyCooldownHelp")}</small>
              </label>
              <label>
                <span>{t("settings.workerRejectedRetry")}</span>
                <input
                  type="number"
                  min="1"
                  value={settings.worker_rejected_retry_after_seconds}
                  onChange={(event) => setNumber("worker_rejected_retry_after_seconds", event.target.value)}
                />
                <small className="field-hint">{t("settings.workerRejectedRetryHelp")}</small>
              </label>
            </div>
          </section>

          <section className="settings-section">
            <div className="settings-section-head">
              <div>
                <h3>{t("settings.authTitle")}</h3>
                <p>{t("settings.authHelp")}</p>
              </div>
              <Badge tone="success">{t("settings.security")}</Badge>
            </div>
            <div className="soft-box" role="status">
              {t("settings.authReadOnly")}
            </div>
          </section>

          <section className="settings-section">
            <div className="settings-section-head">
              <div>
                <h3>{t("settings.retentionTitle")}</h3>
                <p>{t("settings.retentionHelp")}</p>
              </div>
              <Badge tone="medium">{t("settings.maintenance")}</Badge>
            </div>
            <div className="three-col">
              <label>
                <span>{t("settings.logRetention")}</span>
                <input type="number" min="1" value={settings.log_retention_days} onChange={(event) => setNumber("log_retention_days", event.target.value)} />
                <small className="field-hint">{t("settings.logRetentionHelp")}</small>
              </label>
              <label>
                <span>{t("settings.exportRetention")}</span>
                <input
                  type="number"
                  min="1"
                  value={settings.export_retention_days}
                  onChange={(event) => setNumber("export_retention_days", event.target.value)}
                />
                <small className="field-hint">{t("settings.exportRetentionHelp")}</small>
              </label>
              <label>
                <span>{t("settings.notificationRetention")}</span>
                <input
                  type="number"
                  min="1"
                  value={settings.notification_retention_days}
                  onChange={(event) => setNumber("notification_retention_days", event.target.value)}
                />
                <small className="field-hint">{t("settings.notificationRetentionHelp")}</small>
              </label>
            </div>
            <div className="two-col">
              <label>
                <span>{t("settings.projectIdleAlert")}</span>
                <input
                  type="number"
                  min="1"
                  value={settings.project_idle_alert_hours}
                  onChange={(event) => setNumber("project_idle_alert_hours", event.target.value)}
                />
                <small className="field-hint">{t("settings.projectIdleAlertHelp")}</small>
              </label>
              <div className="settings-action-card">
                <div>
                  <strong>{t("settings.cleanupTitle")}</strong>
                  <p>{t("settings.cleanupHelp")}</p>
                </div>
                <button className="ghost-button compact" type="button" onClick={runCleanup} disabled={cleaning}>
                  {cleaning ? <Loader2 className="spin" size={16} /> : <Trash2 size={16} />}
                  {cleaning ? t("settings.cleaning") : t("settings.cleanup")}
                </button>
              </div>
            </div>
          </section>

          <section className="settings-section">
            <div className="settings-section-head">
              <div>
                <h3>{t("settings.healthTitle")}</h3>
                <p>{t("settings.healthHelp")}</p>
              </div>
              <button className="ghost-button compact" type="button" onClick={loadHealth} disabled={healthLoading}>
                {healthLoading ? <Loader2 className="spin" size={16} /> : <RefreshCw size={16} />}
                {healthLoading ? t("settings.refreshingHealth") : t("settings.refreshHealth")}
              </button>
            </div>

            {health ? (
              <>
                <div className="settings-health-grid">
                  <article className={cn("settings-health-card", health.summary.status)}>
                    <span>{t("settings.systemStatus")}</span>
                    <strong>{healthLabel(health.summary.status)}</strong>
                    <small>{t("settings.updatedAt", { time: formatDateTime(health.generated_at) })}</small>
                  </article>
                  <article className="settings-health-card">
                    <span>{t("settings.activeProjects")}</span>
                    <strong>{health.summary.active_projects}</strong>
                    <small>{t("settings.totalProjects", { count: health.stats.projects })}</small>
                  </article>
                  <article className="settings-health-card">
                    <span>{t("settings.onlineWorkers")}</span>
                    <strong>{health.summary.online_workers}</strong>
                    <small>{t("settings.offlineWorkers", { count: health.summary.offline_workers })}</small>
                  </article>
                  <article className="settings-health-card">
                    <span>{t("settings.unreadNotifications")}</span>
                    <strong>{health.stats.notifications_unread}</strong>
                    <small>{t("settings.auditEntries", { count: health.stats.audit_entries })}</small>
                  </article>
                </div>

                <div className="settings-check-list">
                  {health.checks.map((check) => (
                    <article key={check.key} className={cn("settings-check-item", check.status)}>
                      <div className="settings-check-head">
                        <strong>{check.label}</strong>
                        <Badge tone={healthTone(check.status)}>{healthLabel(check.status)}</Badge>
                      </div>
                      <p>{check.summary}</p>
                      {check.detail && <small>{check.detail}</small>}
                    </article>
                  ))}
                </div>

                <div className="settings-alert-block">
                  <div className="settings-alert-head">
                    <strong>{t("settings.alertsTitle")}</strong>
                    <span>{t("settings.alertCount", { count: health.alerts.length })}</span>
                  </div>
                  {health.alerts.length === 0 ? (
                    <div className="soft-box">{t("settings.noAlerts")}</div>
                  ) : (
                    <div className="settings-alert-list">
                      {health.alerts.map((alert, index) => (
                        <article key={`${alert.title}-${index}`} className={cn("settings-alert-item", alert.level)}>
                          <div className="settings-alert-title">
                            <AlertTriangle size={16} />
                            <strong>{alert.title}</strong>
                          </div>
                          {alert.detail && <p>{alert.detail}</p>}
                        </article>
                      ))}
                    </div>
                  )}
                </div>
              </>
            ) : (
              <div className="soft-box" role="status">
                {healthLoading ? t("settings.healthLoading") : t("settings.healthUnavailable")}
              </div>
            )}
          </section>

          <div className="modal-footer">
            <button className="ghost-button" type="button" onClick={onClose}>
              {t("common.close")}
            </button>
            <button className="primary-button compact" type="submit" disabled={saving}>
              {saving ? <Loader2 className="spin" size={18} /> : <Save size={18} />}
              {saving ? t("settings.saving") : t("settings.save")}
            </button>
          </div>
        </form>
      )}
    </Modal>
  );
}
