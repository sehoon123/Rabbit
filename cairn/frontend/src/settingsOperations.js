export const SETTINGS_FALLBACK = Object.freeze({
  step_timeout: 15,
  decide_timeout: 15,
  worker_unhealthy_retry_after_seconds: 5,
  worker_rejected_retry_after_seconds: 5,
  max_failed_login_attempts: 5,
  rate_limit_window_minutes: 15,
  session_duration_hours: 24,
  log_retention_days: 30,
  export_retention_days: 30,
  notification_retention_days: 14,
  project_idle_alert_hours: 12,
});

export function buildPasswordUpdateRequest(form) {
  return {
    path: "/api/auth/password",
    options: {
      method: "POST",
      body: {
        current_password: form.current_password,
        new_password: form.new_password,
      },
    },
  };
}

export function buildSettingsUpdateRequest(settings) {
  return {
    path: "/settings",
    options: { method: "PUT", body: settings },
  };
}

export function buildSettingsCleanupRequest() {
  return {
    path: "/settings/cleanup",
    options: { method: "POST" },
  };
}
