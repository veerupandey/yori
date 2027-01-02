import React from "react";
import {
  AlertTriangle, Brain, CalendarClock, Cpu, FolderOpen, Lock, MessageSquare,
  Monitor, Moon, Plug, RefreshCw, Search, Settings, Sun,
} from "lucide-react";
import { friendlyModelName, NavSpace, ThemeMode } from "../api";
import { YoriMark, YoriMarkStatus } from "./YoriMark";

interface Props {
  space: NavSpace; onSelectSpace: (space: NavSpace) => void; mode: "local" | "hub";
  settingsSubTab?: string; liveConnected: boolean; syncing: boolean; onSync: () => void;
  theme: ThemeMode; onThemeChange: (mode: ThemeMode) => void;
  onOpenPalette: () => void; onOpenModels: () => void; onOpenDiagnostics: () => void;
  activeModel: string | null; readyModelCount: number | null;
  pendingCount: number; scheduleCount: number; fileCount: number;
  yoriStatus?: YoriMarkStatus; quietHoursUntil?: string | null;
  streamOffline: boolean; kagehaReachable: boolean; vaultLocked: boolean;
  onUnlockVault: () => void;
  securityBanner?: { text: string; action: string; onAction: () => void; onDismiss: () => void } | null;
  children: React.ReactNode;
}

const THEMES = [
  { id: "light", label: "Light theme", icon: <Sun size={14} /> },
  { id: "dark", label: "Dark theme", icon: <Moon size={14} /> },
  { id: "system", label: "System theme", icon: <Monitor size={14} /> },
] as const;

export function AppShell({
  space, onSelectSpace, mode, settingsSubTab, liveConnected, syncing, onSync, theme, onThemeChange,
  onOpenPalette, onOpenModels, onOpenDiagnostics, activeModel, readyModelCount, pendingCount, scheduleCount,
  fileCount, yoriStatus = "calm", quietHoursUntil, streamOffline, kagehaReachable, vaultLocked, onUnlockVault, securityBanner, children,
}: Props) {
  const navItems: Array<{ id: NavSpace; label: string; shortLabel: string; icon: React.ReactNode; badge?: number; alert?: boolean }> = [
    { id: "desk", label: "Desk", shortLabel: "Desk", icon: <MessageSquare size={17} />, badge: pendingCount || undefined, alert: pendingCount > 0 },
    { id: "schedule", label: "Schedule", shortLabel: "Schedule", icon: <CalendarClock size={17} />, badge: scheduleCount || undefined },
    { id: "files", label: "Files", shortLabel: "Files", icon: <FolderOpen size={17} />, badge: fileCount || undefined },
    { id: "connections", label: "Connections", shortLabel: "Links", icon: <Plug size={17} /> },
    { id: "memory", label: "Memory", shortLabel: "Memory", icon: <Brain size={17} /> },
    { id: "settings", label: "Settings", shortLabel: "Settings", icon: <Settings size={17} /> },
  ];

  const onRuntimeTab = space === "settings" && settingsSubTab === "runtime";
  const onModelsTab = space === "settings" && settingsSubTab === "models";
  const banners = [
    streamOffline && { key: "stale", icon: <AlertTriangle size={16} />, text: "Live stream disconnected — reconnecting automatically.", action: "Sync Now", primary: true, onClick: onSync },
    !kagehaReachable && !onRuntimeTab && space !== "desk" && { key: "kageha", icon: <AlertTriangle size={16} />, text: "Kageha runtime is not connected. Set up Kageha or check connection diagnostics.", action: "Runtime Settings", primary: true, onClick: onOpenDiagnostics },
    kagehaReachable && vaultLocked && !onModelsTab && space !== "desk" && { key: "vault", icon: <Lock size={16} />, text: "Kageha’s credential vault is locked. Unlock it so saved AI models can run.", action: "Unlock Vault", primary: true, onClick: onUnlockVault },
    kagehaReachable && !vaultLocked && readyModelCount === 0 && !onModelsTab && space !== "desk" && { key: "no_model", icon: <Cpu size={16} />, text: "Connect an AI model to start chatting (OpenAI, Anthropic, Gemini, ChatGPT Codex, or local Ollama).", action: "Connect Model", primary: true, onClick: onOpenModels },
  ].filter(Boolean) as Array<{ key: string; icon: React.ReactNode; text: string; action: string; primary: boolean; onClick: () => void }>;

  const railModelLabel = !kagehaReachable
    ? "Engine offline"
    : vaultLocked
      ? "Credentials locked"
      : friendlyModelName(activeModel) || (readyModelCount === 0 ? "No model set" : readyModelCount == null ? "Checking…" : "Auto model");

  return (
    <div className="shell">
      <aside className="rail" aria-label="Primary navigation">
        <div className="rail-brand">
          <div className="rail-brand-left">
            <YoriMark size={30} status={yoriStatus} />
            <div><div className="rail-wordmark">Yori</div><div className="rail-mode">{mode === "hub" ? "Hosted Desk" : "Personal Desk"}</div></div>
          </div>
          <span className={`live-pill ${liveConnected ? "" : "offline"}`} title={liveConnected ? "Connected to live updates" : "Reconnecting…"}>
            <span className="live-dot" />{liveConnected ? "Live" : "Sync"}
          </span>
        </div>

        <button type="button" className="rail-cmd" onClick={onOpenPalette}>
          <span className="rail-cmd-left"><Search size={14} /><span>Quick jump…</span></span>
          <span className="kbd">⌘K</span>
        </button>

        <nav className="rail-nav" role="tablist" aria-orientation="vertical">
          {navItems.map((item) => (
            <button key={item.id} type="button" role="tab" aria-selected={space === item.id} className={`rail-item ${space === item.id ? "active" : ""}`} onClick={() => onSelectSpace(item.id)}>
              <span className="rail-item-left">{item.icon}<span>{item.label}</span></span>
              {item.badge !== undefined && <span className={`rail-badge ${item.alert ? "alert" : ""}`}>{item.badge}</span>}
            </button>
          ))}
        </nav>

        <div className="rail-footer">
          {quietHoursUntil && (
            <div className="night-lantern-pill" title="Outbound Policy Gate is active: non-urgent proactive updates hold until quiet hours end.">
              <Moon size={12} style={{ color: "var(--warn)", flexShrink: 0 }} />
              <span>Quiet hours · holding until {quietHoursUntil}</span>
            </div>
          )}
          <button type="button" className="rail-model-btn" onClick={!kagehaReachable ? onOpenDiagnostics : onOpenModels} title={activeModel ? `Model: ${activeModel}` : "Configure AI models and runtime"}>
            <Cpu size={14} style={{ color: !kagehaReachable || vaultLocked || readyModelCount === 0 ? "var(--warn)" : "var(--accent)", flexShrink: 0 }} />
            <span className="rail-model-name">{railModelLabel}</span>
          </button>
          <div className="rail-footer-row">
            <div className="theme-toggle" role="group" aria-label="Color theme">
              {THEMES.map((t) => <button key={t.id} type="button" aria-label={t.label} title={t.label} className={theme === t.id ? "active" : ""} onClick={() => onThemeChange(t.id)}>{t.icon}</button>)}
            </div>
            <button type="button" className="btn ghost sm" onClick={onSync} disabled={syncing} aria-label="Sync state">
              <RefreshCw size={13} className={syncing ? "spin" : ""} /> Sync
            </button>
          </div>
        </div>
      </aside>

      <div className="stage">
        <header className="mobile-header">
          <div className="row" style={{ gap: 9 }}>
            <YoriMark size={26} status={yoriStatus} />
            <div><div style={{ fontWeight: 700, fontSize: 15, lineHeight: 1.1 }}>Yori</div><div className="subtle" style={{ fontSize: 11 }}>{navItems.find((n) => n.id === space)?.label}</div></div>
          </div>
          <div className="row" style={{ gap: 6 }}>
            <span className={`live-pill ${liveConnected ? "" : "offline"}`}><span className="live-dot" />{liveConnected ? "Live" : "Offline"}</span>
            <button type="button" className="btn ghost icon-only" aria-label="Quick jump" onClick={onOpenPalette}><Search size={16} /></button>
            <button type="button" className="btn ghost icon-only" aria-label="Sync" onClick={onSync} disabled={syncing}><RefreshCw size={15} className={syncing ? "spin" : ""} /></button>
          </div>
        </header>

        {(banners.length > 0 || securityBanner) && (
          <div className="banners">
            {securityBanner && (
              <div className="banner" role="status">
                <div className="banner-left"><Lock size={16} /><span>{securityBanner.text}</span></div>
                <div className="row" style={{ gap: 6, flexShrink: 0 }}>
                  <button type="button" className="btn sm primary" onClick={securityBanner.onAction}>{securityBanner.action}</button>
                  <button type="button" className="btn ghost sm icon-only" aria-label="Dismiss security reminder" title="Dismiss" onClick={securityBanner.onDismiss} style={{ fontSize: 16, lineHeight: 1 }}>×</button>
                </div>
              </div>
            )}
            {banners.map((b) => (
              <div className="banner" role="alert" key={b.key}>
                <div className="banner-left">{b.icon}<span>{b.text}</span></div>
                <button type="button" className={`btn sm ${b.primary ? "primary" : ""}`} onClick={b.onClick}>{b.action}</button>
              </div>
            ))}
          </div>
        )}

        {children}

        <nav className="mobile-nav" role="tablist" aria-label="Mobile navigation">
          {navItems.map((item) => (
            <button key={item.id} type="button" role="tab" aria-selected={space === item.id} className={space === item.id ? "active" : ""} onClick={() => onSelectSpace(item.id)}>
              {item.icon}<span>{item.shortLabel}</span>{item.alert && <span className="mobile-nav-dot" />}
            </button>
          ))}
        </nav>
      </div>
    </div>
  );
}
