export interface ContactCardInfo {
  phone?: string | null;
  email?: string | null;
  url?: string | null;
}

function renderAvatarPngBase64(): string | null {
  try {
    const canvas = document.createElement("canvas");
    canvas.width = 256;
    canvas.height = 256;
    const ctx = canvas.getContext("2d");
    if (!ctx) return null;

    // Deep charred-pine backdrop matching hero.jpg
    const bg = ctx.createRadialGradient(136, 128, 22, 128, 128, 165);
    bg.addColorStop(0, "#24493f");
    bg.addColorStop(0.58, "#16241f");
    bg.addColorStop(1, "#11100f");
    ctx.fillStyle = bg;
    ctx.fillRect(0, 0, 256, 256);

    // Subtle frosted horizontal sheen
    const sheen = ctx.createLinearGradient(0, 128, 256, 128);
    sheen.addColorStop(0, "rgba(116, 206, 179, 0)");
    sheen.addColorStop(0.5, "rgba(116, 206, 179, 0.24)");
    sheen.addColorStop(1, "rgba(116, 206, 179, 0)");
    ctx.fillStyle = sheen;
    ctx.fillRect(0, 126, 256, 4);

    // Concentric frosted glass ripples
    const rings: Array<[number, number, number, number]> = [
      [134, 128, 88, 0.34],
      [129, 128, 63, 0.56],
      [123, 128, 39, 0.85],
    ];
    for (const [cx, cy, r, alpha] of rings) {
      ctx.beginPath();
      ctx.arc(cx, cy, r, 0, Math.PI * 2);
      ctx.strokeStyle = `rgba(218, 240, 232, ${alpha})`;
      ctx.lineWidth = 4.5;
      ctx.stroke();
    }
    ctx.beginPath();
    ctx.arc(123, 128, 37, 0, Math.PI * 2);
    ctx.fillStyle = "rgba(116, 206, 179, 0.14)";
    ctx.fill();

    ctx.beginPath();
    ctx.arc(123, 128, 10, 0, Math.PI * 2);
    ctx.fillStyle = "#f4f1ea";
    ctx.fill();

    const dataUrl = canvas.toDataURL("image/png");
    const prefix = "data:image/png;base64,";
    return dataUrl.startsWith(prefix) ? dataUrl.slice(prefix.length) : null;
  } catch {
    return null;
  }
}

const cleanVcardVal = (raw?: string | null) => (raw || "").replace(/[\r\n;]+/g, " ").trim();

export function downloadYoriContactCard(info: ContactCardInfo): boolean {
  const lines = [
    "BEGIN:VCARD",
    "VERSION:3.0",
    "N:;Yori;;;",
    "FN:Yori",
    "ORG:Yori Personal Chief of Staff",
    "TITLE:Personal Assistant",
    "NOTE:Private Chief of Staff with quiet hours, one-tap approvals, and delivery receipts.",
  ];
  const phone = cleanVcardVal(info.phone);
  if (phone) lines.push(`TEL;TYPE=CELL,VOICE:${phone}`);
  const email = cleanVcardVal(info.email);
  if (email) lines.push(`EMAIL;TYPE=INTERNET:${email}`);
  const url = cleanVcardVal(info.url);
  if (url && /^https?:\/\//i.test(url)) lines.push(`URL:${url}`);
  const avatar = renderAvatarPngBase64();
  if (avatar) lines.push(`PHOTO;ENCODING=b;TYPE=PNG:${avatar}`);
  lines.push("END:VCARD", "");

  const blob = new Blob([lines.join("\r\n")], { type: "text/vcard;charset=utf-8" });
  const href = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = href;
  a.download = "Yori.vcf";
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(href), 1000);
  return true;
}
