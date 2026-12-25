export type YoriMarkStatus = "calm" | "working" | "waiting";

export function YoriMark({
  size = 28,
  status = "calm",
  className,
}: {
  size?: number;
  status?: YoriMarkStatus;
  className?: string;
}) {
  const statusClass =
    status === "working" ? "yori-mark-working" : status === "waiting" ? "yori-mark-waiting" : "";
  const classes = ["yori-mark", statusClass, className].filter(Boolean).join(" ");
  const ringStroke = status === "waiting" ? "var(--warn)" : "var(--accent-ink)";

  return (
    <svg width={size} height={size} viewBox="0 0 32 32" fill="none" aria-hidden="true" className={classes}>
      <rect width="32" height="32" rx="9" fill="var(--accent)" />
      <circle cx="16.4" cy="16" r="11.2" stroke={ringStroke} strokeWidth="1.2" opacity="0.34" className="yori-ring-outer" />
      <circle cx="15.8" cy="16" r="7.8" stroke={ringStroke} strokeWidth="1.45" opacity="0.62" className="yori-ring-mid" />
      <circle cx="15.2" cy="16" r="4.3" fill={ringStroke} fillOpacity="0.16" stroke={ringStroke} strokeWidth="1.65" opacity="0.95" className="yori-ring-core" />
      <circle cx="15.2" cy="16" r="1.45" fill={ringStroke} />
    </svg>
  );
}
