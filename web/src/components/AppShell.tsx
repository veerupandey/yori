import React from "react";
import {
  AlertTriangle,
  Brain,
  CalendarClock,
  Cpu,
  FolderOpen,
  Lock,
  MessageSquare,
  Monitor,
  Moon,
  Plug,
  RefreshCw,
  Search,
  Settings,
  Sun,
} from "lucide-react";
import { NavSpace, ThemeMode } from "../api";
import { YoriMark } from "./YoriMark";

interface Props {
  space: NavSpace;
  onSelectSpace: (space: NavSpace) => void;
  mode: "local" | "hub";
  liveConnected: boolean;
  syncing: boolean;
  onSync: () => void;
  theme: ThemeMode;
  onThemeChange: (mode: ThemeMode) => void;
  onOpenPalette: () => void;
  onOpenModels: () => void;
  onOpenDiagnostics: () => void;
  activeModel: string | null;
  pendingCount: number;
  scheduleCount: number;
  fileCount: number;
  staleScreen: boolean;
  kagehaReachable: boolean;
  vaultLocked: boolean;
  onUnlockVault: () => void;
  children: React.ReactNode;
}

export function AppShell({
  space,
  onSelectSpace,
  mode,
  liveConnected,
  syncing,
  onSync,
  theme,
  onThemeChange,
  onOpenPalette,
  onOpenModels,
  onOpenDiagnostics,
  activeModel,
  pendingCount,
  scheduleCount,
  fileCount,
  staleScreen,
  kagehaReachable,
  vaultLocked,
  onUnlockVault,
  children,
}: Props) {
  const navItems: Array<{
    id: NavSpace;
    label: string;
    shortLabel: string;
    icon: React.ReactNode;
    badge?: number;
    alert?: boolean;
  }> = [
    {
      id: "desk",
      label: "Desk",
      shortLabel: "Desk",
      icon: <MessageSquare size={17} />,
      badge: pendingCount || undefined,
      alert: pendingCount > 0,
    },
    {
      id: "schedule",
      label: "Schedule",
      shortLabel: "Schedule",
      icon: <CalendarClock size={17} />,
      badge: scheduleCount || undefined,
    },
    {
      id: "files",
      label: "Files",
      shortLabel: "Files",
      icon: <FolderOpen size={17} />,
      badge: fileCount || undefined,
    },
    {
      id: "connections",
      label: "Connections",
      shortLabel: "Connect",
      icon: <Plug size={17} />,
    },
    {
      id: "memory",
      label: "Memory",
      shortLabel: "Memory",
      icon: <Brain size={17} />,
    },
    {
      id: "settings",
      label: "Settings",
      shortLabel: "Settings",
      icon: <Settings size={17} />,
    },
  ];

  const hasBanners = staleScreen || !kagehaReachable || (kagehaReachable && vaultLocked);

  return (
    <div className="shell">
      <aside className="rail" aria-label="Primary navigation">
        <div className="rail-brand">
          <div className="rail-brand-left">
            <YoriMark size={30} />
            <div>
              <div className="rail-wordmark">Yori</div>
              <div className="rail-mode">{mode === "hub" ? "Hosted Desk" : "Personal Desk"}</div>
            </div>
          </div>
          <span
            className={`live-pill ${liveConnected ? "" : "offline"}`}
            title={liveConnected ? "Connected to live updates" : "Reconnecting…"}
          >
            <span className="live-dot" />
            {liveConnected ? "Live" : "Sync"}
          </span>
        </div>

        <button type="button" className="rail-cmd" onClick={onOpenPalette}>
          <span className="rail-cmd-left">
            <Search size={14} />
            <span>Quick jump…</span>
          </span>
          <span className="kbd">⌘K</span>
        </button>

        <nav className="rail-nav" role="tablist" aria-orientation="vertical">
          {navItems.map((item) => (
            <button
              key={item.id}
              type="button"
              role="tab"
              aria-selected={space === item.id}
              className={`rail-item ${space === item.id ? "active" : ""}`}
              onClick={() => onSelectSpace(item.id)}
            >
              <span className="rail-item-left">
                {item.icon}
                <span>{item.label}</span>
              </span>
              {item.badge !== undefined && (
                <span className={`rail-badge ${item.alert ? "alert" : ""}`}>{item.badge}</span>
              )}
            </button>
          ))}
        </nav>

        <div className="rail-footer">
          <button
            type="button"
            className="rail-model-btn"
            onClick={onOpenModels}
            title="Configure AI models and providers"
          >
            <Cpu size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
            <span className="rail-model-name">{activeModel || "Auto model"}</span>
          </button>

          <div className="rail-footer-row">
            <div className="theme-toggle" role="group" aria-label="Color theme">
              {(
                [
                  { id: "light", label: "Light theme", icon: <Sun size={14} /> },
                  { id: "dark", label: "Dark theme", icon: <Moon size={14} /> },
                  { id: "system", label: "System theme", icon: <Monitor size={14} /> },
                ] as const
              ).map((t) => (
                <button
                  key={t.id}
                  type="button"
                  aria-label={t.label}
                  title={t.label}
                  className={theme === t.id ? "active" : ""}
                  onClick={() => onThemeChange(t.id)}
                >
                  {t.icon}
                </button>
              ))}
            </div>

            <button
              type="button"
              className="btn ghost sm"
              onClick={onSync}
              disabled={syncing}
              aria-label="Sync state"
            >
              <RefreshCw size={13} className={syncing ? "spin" : ""} />
              Sync
            </button>
          </div>
        </div>
      </aside>

      <div className="stage">
        <header className="mobile-header">
          <div className="row" style={{ gap: 9 }}>
            <YoriMark size={26} />
            <div>
              <div style={{ fontWeight: 700, fontSize: 15, lineHeight: 1.1 }}>Yori</div>
              <div className="subtle" style={{ fontSize: 11 }}>
                {navItems.find((n) => n.id === space)?.label}
              </div>
            </div>
          </div>
          <div className="row" style={{ gap: 6 }}>
            <span className={`live-pill ${liveConnected ? "" : "offline"}`}>
              <span className="live-dot" />
              {liveConnected ? "Live" : "Offline"}
            </span>
            <button
              type="button"
              className="btn ghost icon-only"
              aria-label="Quick jump"
              onClick={onOpenPalette}
            >
              <Search size={16} />
            </button>
            <button
              type="button"
              className="btn ghost icon-only"
              aria-label="Sync"
              onClick={onSync}
              disabled={syncing}
            >
              <RefreshCw size={15} className={syncing ? "spin" : ""} />
            </button>
          </div>
        </header>

        {hasBanners && (
          <div className="banners">
            {staleScreen && (
              <div className="banner" role="alert">
                <div className="banner-left">
                  <AlertTriangle size={16} />
                  <span>Live stream interrupted — some items may be stale.</span>
                </div>
                <button type="button" className="btn primary sm" onClick={onSync}>
                  Reconnect
                </button>
              </div>
            )}
            {!kagehaReachable && (
              <div className="banner" role="alert">
                <div className="banner-left">
                  <AlertTriangle size={16} />
                  <span>Kageha runtime is unreachable. Check runtime connection diagnostics.</span>
                </div>
                <button type="button" className="btn sm" onClick={onOpenDiagnostics}>
                  Diagnostics
                </button>
              </div>
            )}
            {kagehaReachable && vaultLocked && (
              <div className="banner" role="alert">
                <div className="banner-left">
                  <Lock size={16} />
                  <span>Kageha’s credential vault is locked. Unlock it so saved AI models can run.</span>
                </div>
                <button type="button" className="btn primary sm" onClick={onUnlockVault}>
                  Unlock Vault
                </button>
              </div>
            )}
          </div>
        )}

        {children}

        <nav className="mobile-nav" role="tablist" aria-label="Mobile navigation">
          {navItems.map((item) => (
            <button
              key={item.id}
              type="button"
              role="tab"
              aria-selected={space === item.id}
              className={space === item.id ? "active" : ""}
              onClick={() => onSelectSpace(item.id)}
            >
              {item.icon}
              <span>{item.shortLabel}</span>
              {item.alert && <span className="mobile-nav-dot" />}
            </button>
          ))}
        </nav>
      </div>
    </div>
  );
}
