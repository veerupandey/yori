import React from "react";

interface Props {
  size?: number;
  className?: string;
}

export function YoriMark({ size = 28, className }: Props) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 32 32"
      fill="none"
      aria-hidden="true"
      className={className}
    >
      <rect width="32" height="32" rx="9" fill="var(--accent)" />
      <path
        d="M9.5 10.2L16 17.1L22.5 10.2M16 17.1V22.8"
        stroke="var(--accent-ink)"
        strokeWidth="2.5"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle cx="16" cy="8.5" r="1.4" fill="var(--accent-ink)" opacity="0.85" />
    </svg>
  );
}
