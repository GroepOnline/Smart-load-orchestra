import type { AttemptAnnotationRecord } from "./types";

function escapeHtml(raw: string): string {
  return raw
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function isSafeHttpUrl(rawUrl: string): boolean {
  const trimmed = rawUrl.trim();
  return /^https?:\/\/[^\s"'<>]+$/i.test(trimmed);
}

function renderInline(escaped: string): string {
  const codeSpans: string[] = [];
  let text = escaped.replace(/`([^`\n]+)`/g, (_match, code: string) => {
    const idx = codeSpans.push(`<code>${code}</code>`) - 1;
    return `@@CHEFCODE${idx}@@`;
  });

  text = text.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_match, label: string, url: string) => {
    const unescapedUrl = url.replaceAll("&amp;", "&");
    if (!isSafeHttpUrl(unescapedUrl)) {
      return label;
    }
    return `<a href="${escapeHtml(unescapedUrl)}" target="_blank" rel="noopener noreferrer">${label}</a>`;
  });

  text = text.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  text = text.replace(/(^|[^*])\*([^*\n]+)\*/g, "$1<em>$2</em>");

  return text.replace(/@@CHEFCODE(\d+)@@/g, (_match, idx: string) => codeSpans[Number(idx)] ?? "");
}

function parseTableCells(line: string): string[] {
  const trimmed = line.trim().replace(/^\|/, "").replace(/\|$/, "");
  return trimmed.split("|").map((cell) => cell.trim());
}

function isTableSeparator(line: string): boolean {
  const cells = parseTableCells(line);
  return cells.length > 0 && cells.every((c) => /^:?-{3,}:?$/.test(c));
}

function flushParagraph(buf: string[], out: string[]): void {
  if (buf.length === 0) return;
  out.push(`<p>${buf.map((l) => renderInline(escapeHtml(l))).join("<br>")}</p>`);
  buf.length = 0;
}

/**
 * Renders untrusted Markdown into strictly sanitized HTML.
 * All input is HTML-escaped before Markdown formatting is applied, and only
 * http(s) links are allowed, preventing script or raw HTML injection.
 */
export function renderSafeMarkdown(source: string): string {
  if (!source?.trim()) return "";
  const lines = source.replaceAll("\r\n", "\n").replaceAll("\r", "\n").split("\n");
  const out: string[] = [];
  const paragraph: string[] = [];

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i] ?? "";
    const trimmed = line.trim();

    if (trimmed.startsWith("```")) {
      flushParagraph(paragraph, out);
      const codeLines: string[] = [];
      i++;
      while (i < lines.length && !(lines[i] ?? "").trim().startsWith("```")) {
        codeLines.push(lines[i] ?? "");
        i++;
      }
      out.push(`<pre class="md-code"><code>${escapeHtml(codeLines.join("\n"))}</code></pre>`);
      continue;
    }

    if (trimmed === "") {
      flushParagraph(paragraph, out);
      continue;
    }

    const headingMatch = /^(#{1,6})\s+(.+)$/.exec(trimmed);
    if (headingMatch) {
      flushParagraph(paragraph, out);
      const level = Math.min(headingMatch[1].length + 2, 6);
      out.push(`<h${level} class="md-heading">${renderInline(escapeHtml(headingMatch[2]))}</h${level}>`);
      continue;
    }

    if (trimmed.includes("|") && i + 1 < lines.length && isTableSeparator(lines[i + 1] ?? "")) {
      flushParagraph(paragraph, out);
      const headers = parseTableCells(trimmed);
      i += 2;
      const rows: string[][] = [];
      while (i < lines.length && (lines[i] ?? "").trim().includes("|")) {
        rows.push(parseTableCells(lines[i] ?? ""));
        i++;
      }
      i--;
      const thead = `<thead><tr>${headers.map((h) => `<th>${renderInline(escapeHtml(h))}</th>`).join("")}</tr></thead>`;
      const tbody =
        rows.length > 0
          ? `<tbody>${rows.map((r) => `<tr>${r.map((c) => `<td>${renderInline(escapeHtml(c))}</td>`).join("")}</tr>`).join("")}</tbody>`
          : "";
      out.push(`<div class="md-table-wrap"><table class="md-table">${thead}${tbody}</table></div>`);
      continue;
    }

    if (/^[-*]\s+/.test(trimmed)) {
      flushParagraph(paragraph, out);
      const items: string[] = [];
      while (i < lines.length && /^[-*]\s+/.test((lines[i] ?? "").trim())) {
        items.push((lines[i] ?? "").trim().replace(/^[-*]\s+/, ""));
        i++;
      }
      i--;
      out.push(
        `<ul class="md-list">${items.map((item) => `<li>${renderInline(escapeHtml(item))}</li>`).join("")}</ul>`,
      );
      continue;
    }

    if (/^\d+\.\s+/.test(trimmed)) {
      flushParagraph(paragraph, out);
      const items: string[] = [];
      while (i < lines.length && /^\d+\.\s+/.test((lines[i] ?? "").trim())) {
        items.push((lines[i] ?? "").trim().replace(/^\d+\.\s+/, ""));
        i++;
      }
      i--;
      out.push(
        `<ol class="md-list">${items.map((item) => `<li>${renderInline(escapeHtml(item))}</li>`).join("")}</ol>`,
      );
      continue;
    }

    paragraph.push(line);
  }

  flushParagraph(paragraph, out);
  return out.join("\n");
}

export function formatAnnotationLocation(ann: AttemptAnnotationRecord): string {
  if (!ann.file) return "";
  if (!ann.line) return ann.file;
  if (!ann.col) return `${ann.file}:${ann.line}`;
  return `${ann.file}:${ann.line}:${ann.col}`;
}

export function annotationTone(level: string): "err" | "warn" | "info" {
  switch (level.toLowerCase()) {
    case "error":
      return "err";
    case "warning":
      return "warn";
    default:
      return "info";
  }
}
