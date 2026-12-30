import { describe, expect, it } from "@effect/vitest";

import {
  formatCompactSummaryValidationError,
  validateCompactMailboxSummary,
} from "./MailboxSummaryValidation.ts";

describe("MailboxSummaryValidation", () => {
  it("accepts plain-English compact summaries within sentence and word limits", () => {
    const validExamples = [
      "A sibling agent finished the schema changes and asked for a quick review of the migration plan.",
      "The researcher found a simpler approach for caching sessions and wants to confirm before continuing. No code changed yet.",
      "The build broke after a shared type changed in TypeScript. The implementer asks whether to update callers or revert the interface. Waiting for your guidance.",
      "Someone reported a blocker on the staging branch on GitHub. None of the workers proceeded yet.",
    ];

    for (const summary of validExamples) {
      const result = validateCompactMailboxSummary(summary);
      expect(result.valid, `Expected valid summary: "${summary}"`).toBe(true);
      if (result.valid) {
        expect(result.sentenceCount).toBeLessThanOrEqual(3);
        expect(result.wordCount).toBeLessThanOrEqual(30);
      }
    }
  });

  it("rejects empty summaries with actionable feedback", () => {
    const result = validateCompactMailboxSummary("   ");
    expect(result.valid).toBe(false);
    if (!result.valid) {
      expect(result.violations.map((v) => v.rule)).toContain("empty");
      expect(formatCompactSummaryValidationError(result)).toContain("cannot be empty");
    }
  });

  it("rejects summaries exceeding 3 sentences", () => {
    const fourSentences =
      "Worker finished the draft. Reviewer left comments. Tests are running now. Waiting for your signoff.";
    const result = validateCompactMailboxSummary(fourSentences);
    expect(result.valid).toBe(false);
    if (!result.valid) {
      expect(result.sentenceCount).toBe(4);
      expect(result.violations.map((v) => v.rule)).toContain("max_sentences");
      expect(formatCompactSummaryValidationError(result)).toContain("maximum is 3 sentences");
    }

    const fourLines = "Line alpha\nLine beta\nLine gamma\nLine delta";
    const lineResult = validateCompactMailboxSummary(fourLines);
    expect(lineResult.valid).toBe(false);
    if (!lineResult.valid) {
      expect(lineResult.violations.map((v) => v.rule)).toContain("max_sentences");
    }
  });

  it("rejects summaries exceeding 30 words with exact word count guidance", () => {
    const thirtyOneWords = Array.from(
      { length: 31 },
      (_, i) => `word${String.fromCharCode(97 + (i % 26))}`,
    ).join(" ");
    const result = validateCompactMailboxSummary(`${thirtyOneWords}.`);
    expect(result.valid).toBe(false);
    if (!result.valid) {
      expect(result.wordCount).toBe(31);
      expect(result.violations.map((v) => v.rule)).toContain("max_words");
      expect(formatCompactSummaryValidationError(result)).toContain("31 words");
      expect(formatCompactSummaryValidationError(result)).toContain("maximum is 30 words");
    }
  });

  it("rejects digits, numeric words, and unit counts", () => {
    const invalidWithNumbers = [
      "The build failed with 3 broken checks.",
      "Review pull request #42 before merging.",
      "Five workers finished the migration task.",
      "The change reduced runtime by one second.",
      "Half a dozen files were updated.",
    ];

    for (const summary of invalidWithNumbers) {
      const result = validateCompactMailboxSummary(summary);
      expect(result.valid, `Expected numbers rejection: "${summary}"`).toBe(false);
      if (!result.valid) {
        expect(result.violations.map((v) => v.rule)).toContain("numbers");
      }
    }
  });

  it("rejects stats, percentages, ratios, and measurement terms", () => {
    const invalidWithStats = [
      "Latency increased on the authentication service after the change.",
      "Test coverage dropped on the shared module.",
      "The benchmark showed lower throughput on staging.",
      "The pass rate declined after the latest commit.",
      "Cache hit rate fell during the verification run.",
      "Memory grew by twenty percent overnight.",
    ];

    for (const summary of invalidWithStats) {
      const result = validateCompactMailboxSummary(summary);
      expect(result.valid, `Expected stats rejection: "${summary}"`).toBe(false);
      if (!result.valid) {
        expect(result.violations.map((v) => v.rule)).toContain("stats");
      }
    }
  });

  it("rejects task-specific abbreviations, acronyms, dotted shorthand, and code identifiers", () => {
    const invalidWithAbbreviations = [
      "The PR broke CI on the main branch.",
      "The implementer updated the API contract and asked the PM to confirm.",
      "The KOT worker flagged drift in the MCP handler.",
      "AuthZ failed when verifying the JWT token.",
      "Please check config. and e.g. the routing table.",
      "Changes to keep_on_track are ready for review.",
      "Running w/o credentials failed on staging.",
      "This is WIP and needs LGTM before shipping.",
    ];

    for (const summary of invalidWithAbbreviations) {
      const result = validateCompactMailboxSummary(summary);
      expect(result.valid, `Expected abbreviation rejection: "${summary}"`).toBe(false);
      if (!result.valid) {
        expect(result.violations.map((v) => v.rule)).toContain("abbreviations");
      }
    }
  });

  it("reports all simultaneous violations cleanly in one actionable message", () => {
    const result = validateCompactMailboxSummary(
      "PR #12 broke CI with 15% latency regression on API.",
    );
    expect(result.valid).toBe(false);
    if (!result.valid) {
      const rules = result.violations.map((v) => v.rule);
      expect(rules).toContain("numbers");
      expect(rules).toContain("stats");
      expect(rules).toContain("abbreviations");
      const formatted = formatCompactSummaryValidationError(result);
      expect(formatted).toContain("Compact summary rejected");
      expect(formatted).toContain("PR");
      expect(formatted).toContain("15%");
    }
  });
});
