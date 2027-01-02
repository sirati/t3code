import { describe, expect, it } from "vite-plus/test";

import {
  formatCompactUsageLimitEta,
  subagentCardDetail,
  subagentCardPreview,
  subagentDetailPreview,
  subagentGroupSummary,
  subagentUsageLimitedStatusLabel,
  summarizeSubagentStatuses,
} from "./subagentDisplay.js";

describe("subagentDetailPreview", () => {
  it("prefers progress for live work and results for settled work", () => {
    const details = { progress: "Reading files", result: "Found two\n  problems" };
    expect(subagentDetailPreview({ ...details, status: "running" })).toBe("Reading files");
    expect(subagentDetailPreview({ ...details, status: "completed" })).toBe("Found two problems");
    expect(
      subagentDetailPreview({ status: "failed", progress: "Last progress", result: " " }),
    ).toBe("Last progress");
    expect(subagentDetailPreview({ status: "pending" })).toBeNull();
  });

  it("cuts long previews without splitting a grapheme", () => {
    const preview = (prefix: string, grapheme: string) =>
      subagentDetailPreview({
        status: "running",
        progress: `${prefix}${grapheme}${"x".repeat(9)}`,
      });
    expect(preview("a".repeat(278), "🇺🇸")).toBe(`${"a".repeat(278)}…`);
    expect(preview("a".repeat(276), "👩‍💻")).toBe(`${"a".repeat(276)}…`);
    expect(preview("a".repeat(279), "e\u0301")).toBe(`${"a".repeat(279)}…`);
  });
});

describe("subagent card text", () => {
  it("drops Markdown syntax and keeps the words", () => {
    const result =
      "Summary.\n\n## Follow-up\n**Result:** fixed *all* of `snake_case`\n- see [docs](https://a.dev)";
    const text = "Summary. Follow-up Result: fixed all of snake_case see docs";
    expect(subagentCardDetail(result)).toBe(text);
    expect(subagentCardPreview({ status: "completed", result })).toBe(text);
    expect(subagentCardPreview({ status: "running", progress: "_Reading_ files" })).toBe(
      "Reading files",
    );
  });

  it("keeps characters that are not Markdown syntax", () => {
    for (const literal of [
      "The parser treats # as a comment marker.",
      "Issue #12: 2 * 3 * 4 = 24 and a*b*c",
      "Matched src/**/*.ts and test/**/*.ts, then *.ts,*.js",
      "Renamed my_var_name in __init__.py and _private_ones",
    ]) {
      expect(subagentCardDetail(literal)).toBe(literal);
      expect(subagentCardPreview({ status: "completed", result: literal })).toBe(literal);
    }
    expect(subagentCardDetail("**Added** `__init__.py` under `src/**/*.ts`")).toBe(
      "Added __init__.py under src/**/*.ts",
    );
  });

  it("hides the placeholder a child task ends with", () => {
    const result = "Child task ended with status completed";
    expect(subagentCardDetail(result)).toBeNull();
    expect(subagentCardPreview({ status: "completed", result })).toBeNull();
  });
});

describe("usage-limited subagent display", () => {
  it("treats usage_limited subagents as active rather than failed and summarizes their count", () => {
    const summary = subagentGroupSummary([{ status: "usage_limited" }, { status: "completed" }], 2);
    expect(summary.active).toBe(true);
    expect(summary.failed).toBe(false);
    expect(summarizeSubagentStatuses(["running", "usage_limited", "completed", "failed"])).toBe(
      "1 working · 1 limited · 1 done · 1 failed",
    );
  });

  it("formats compact resume ETAs and fallback status labels", () => {
    const sameDay = formatCompactUsageLimitEta(
      "2026-12-23T18:30:00.000Z",
      Date.parse("2026-12-23T16:00:00.000Z"),
      "en-US",
    );
    expect(sameDay).not.toBeNull();
    expect(subagentUsageLimitedStatusLabel(sameDay)).toBe(`Usage limited · Resumes ${sameDay}`);
    expect(subagentUsageLimitedStatusLabel(null)).toBe("Usage limited");
  });
});
