import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Bell, CheckCheck, Inbox, Loader2, Trash2 } from "lucide-react";

import { apiRequest } from "../../api";
import { errorMessageDescriptor } from "../../i18n/core.js";
import { useI18n } from "../../i18n/index.jsx";
import { cn, groupNotificationsByDate, go, notificationLevelLabel } from "../../utils";

export default function NotificationBell({ setToast }) {
  const { t, formatDateTime } = useI18n();
  const [count, setCount] = useState(0);
  const [open, setOpen] = useState(false);
  const [items, setItems] = useState([]);
  const [loading, setLoading] = useState(false);
  const [filter, setFilter] = useState("all");
  const wrapRef = useRef(null);
  const panelId = "notification-panel";

  const loadCount = useCallback(async () => {
    try {
      const res = await apiRequest("/api/notifications/unread-count");
      setCount(Number(res?.count) || 0);
    } catch {
      // Keep the last badge value when the polling request fails.
    }
  }, []);

  useEffect(() => {
    loadCount();
    const timer = window.setInterval(loadCount, 10000);
    return () => window.clearInterval(timer);
  }, [loadCount]);

  useEffect(() => {
    const onClick = (event) => {
      if (wrapRef.current && !wrapRef.current.contains(event.target)) setOpen(false);
    };
    document.addEventListener("mousedown", onClick);
    return () => document.removeEventListener("mousedown", onClick);
  }, []);

  const showError = useCallback((error, fallbackKey) => {
    if (!setToast) return;
    setToast({
      type: "danger",
      ...(error?.message
        ? { message: error.message, uncertain: error.uncertain }
        : errorMessageDescriptor(error, { messageKey: fallbackKey })),
    });
  }, [setToast]);

  const loadList = useCallback(async () => {
    setLoading(true);
    try {
      const list = await apiRequest("/api/notifications?limit=50");
      setItems(Array.isArray(list) ? list : []);
      await loadCount();
    } catch (error) {
      showError(error, "notification.loadFailed");
    } finally {
      setLoading(false);
    }
  }, [loadCount, showError]);

  const togglePanel = async () => {
    const next = !open;
    setOpen(next);
    if (next) await loadList();
  };

  const markAllRead = async () => {
    try {
      const res = await apiRequest("/api/notifications/read", { method: "POST" });
      setCount(Number(res?.count) || 0);
      setItems((prev) => prev.map((item) => ({ ...item, read: true })));
    } catch (error) {
      showError(error, "common.operationFailed");
    }
  };

  const markRead = async (ids) => {
    if (!ids?.length) return;
    try {
      const res = await apiRequest("/api/notifications/read", { method: "POST", body: { ids } });
      setCount(Number(res?.count) || 0);
      setItems((prev) => prev.map((item) => (ids.includes(item.id) ? { ...item, read: true } : item)));
    } catch (error) {
      showError(error, "common.operationFailed");
    }
  };

  const clearAll = async () => {
    try {
      await apiRequest("/api/notifications", { method: "DELETE" });
      setItems([]);
      setCount(0);
    } catch (error) {
      showError(error, "common.operationFailed");
    }
  };

  const openNotification = async (item) => {
    if (!item.read) await markRead([item.id]);
    if (item.link) {
      setOpen(false);
      go(item.link);
    }
  };

  const filteredItems = useMemo(() => {
    if (filter === "unread") return items.filter((item) => !item.read);
    if (filter === "warning") return items.filter((item) => ["warning", "danger"].includes(item.level));
    return items;
  }, [filter, items]);

  const groupedItems = useMemo(() => groupNotificationsByDate(filteredItems), [filteredItems]);
  const unreadCount = useMemo(() => items.filter((item) => !item.read).length, [items]);
  const warningCount = useMemo(() => items.filter((item) => ["warning", "danger"].includes(item.level)).length, [items]);
  const filterTabs = [
    { key: "all", label: t("notification.all"), count: items.length },
    { key: "unread", label: t("notification.unread"), count: unreadCount },
    { key: "warning", label: t("notification.warning"), count: warningCount },
  ];

  return (
    <div className="notification-wrap" ref={wrapRef}>
      <button
        className="icon-button notification-button"
        type="button"
        onClick={togglePanel}
        aria-label={t("notification.bellLabel", { count })}
        aria-expanded={open}
        aria-controls={open ? panelId : undefined}
        title={t("notification.title")}
      >
        <Bell size={16} />
        {count > 0 && <span className="notification-dot">{count > 99 ? "99+" : count}</span>}
      </button>
      {open && (
        <div className="notification-panel" id={panelId}>
          <header className="notification-panel-head">
            <div className="notification-panel-title">
              <strong>{t("notification.title")}</strong>
              <small>{unreadCount ? t("notification.unreadCount", { count: unreadCount }) : t("notification.allReadState")}</small>
            </div>
            <div className="notification-actions">
              <button type="button" onClick={markAllRead} disabled={!unreadCount}>
                <CheckCheck size={14} />
                {t("notification.markAllRead")}
              </button>
              <button type="button" className="danger" onClick={clearAll} disabled={!items.length}>
                <Trash2 size={14} />
                {t("notification.clear")}
              </button>
            </div>
          </header>
          <div className="notification-filter-tabs" role="group" aria-label={t("notification.filter")}>
            {filterTabs.map((tab) => (
              <button
                key={tab.key}
                type="button"
                aria-pressed={filter === tab.key}
                className={cn("notification-filter-tab", filter === tab.key && "active")}
                onClick={() => setFilter(tab.key)}
              >
                <span>{tab.label}</span>
                <strong>{tab.count}</strong>
              </button>
            ))}
          </div>
          <div className="notification-list">
            {loading ? (
              <div className="search-empty">
                <Loader2 className="spin" size={16} />
                <span>{t("common.loading")}</span>
              </div>
            ) : filteredItems.length === 0 ? (
              <div className="search-empty">
                <Inbox size={18} />
                <span>{filter === "all" ? t("notification.none") : t("notification.noneFiltered")}</span>
              </div>
            ) : (
              groupedItems.map(([date, entries]) => (
                <section className="notification-group" key={date || "unknown"}>
                  <div className="notification-group-label">{date || t("notification.unknownDate")}</div>
                  {entries.map((item) => (
                    <button
                      key={item.id}
                      type="button"
                      className={cn("notification-item", !item.read && "unread", item.link && "linked")}
                      onClick={() => openNotification(item)}
                    >
                      <span className={cn("notification-level", item.level || "info")} aria-hidden="true" />
                      <span className="sr-only">{notificationLevelLabel(t, item.level || "info")}</span>
                      <span className="notification-item-main">
                        <strong>{item.title}</strong>
                        {item.body && <p>{item.body}</p>}
                        <small>{formatDateTime(item.created_at)}</small>
                      </span>
                    </button>
                  ))}
                </section>
              ))
            )}
          </div>
        </div>
      )}
    </div>
  );
}
