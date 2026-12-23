export const MAX_COMPACT_SUMMARY_SENTENCES = 3;
export const MAX_COMPACT_SUMMARY_WORDS = 30;

export type CompactSummaryViolationRule =
  | "empty"
  | "max_sentences"
  | "max_words"
  | "numbers"
  | "stats"
  | "abbreviations";

export interface CompactSummaryViolation {
  readonly rule: CompactSummaryViolationRule;
  readonly message: string;
  readonly offendingTokens: ReadonlyArray<string>;
}

export type CompactSummaryValidationResult =
  | {
      readonly valid: true;
      readonly normalized: string;
      readonly sentenceCount: number;
      readonly wordCount: number;
    }
  | {
      readonly valid: false;
      readonly sentenceCount: number;
      readonly wordCount: number;
      readonly violations: ReadonlyArray<CompactSummaryViolation>;
    };

const DIGIT_OR_FRACTION_RE = /[\d\u00BC-\u00BE\u2150-\u215E]/;

const NUMBER_WORDS = new Set([
  "zero",
  "two",
  "three",
  "four",
  "five",
  "six",
  "seven",
  "eight",
  "nine",
  "ten",
  "eleven",
  "twelve",
  "thirteen",
  "fourteen",
  "fifteen",
  "sixteen",
  "seventeen",
  "eighteen",
  "nineteen",
  "twenty",
  "thirty",
  "forty",
  "fifty",
  "sixty",
  "seventy",
  "eighty",
  "ninety",
  "hundred",
  "hundreds",
  "thousand",
  "thousands",
  "million",
  "millions",
  "billion",
  "billions",
  "trillion",
  "trillions",
  "dozen",
  "dozens",
]);

const ONE_PLUS_UNIT_RE =
  /\bone\s+(?:percent|percentage|ms|sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|week|weeks|month|months|year|years|byte|bytes|kb|mb|gb|tb|file|files|test|tests|error|errors|line|lines|commit|commits|issue|issues|retry|retries|attempt|attempts|token|tokens|point|points)\b/gi;

const STAT_SYMBOL_RE = /[%±×≥≤µ°]/;
const RATIO_OR_DELTA_RE = /(?:^|\s)(?:[+-]\d|\d+\s*\/\s*\d+|\d+x\b|x\d+\b)/i;

const STAT_WORDS = new Set([
  "percent",
  "percentage",
  "percentages",
  "percentile",
  "percentiles",
  "ratio",
  "ratios",
  "latency",
  "latencies",
  "throughput",
  "metric",
  "metrics",
  "stat",
  "stats",
  "statistic",
  "statistics",
  "statistical",
  "benchmark",
  "benchmarks",
  "score",
  "scores",
  "avg",
  "average",
  "averages",
  "median",
  "mean",
  "stddev",
  "variance",
  "qps",
  "rps",
  "tps",
  "fps",
  "rpm",
  "coverage",
  "millisecond",
  "milliseconds",
  "microsecond",
  "microseconds",
  "nanosecond",
  "nanoseconds",
  "kilobyte",
  "kilobytes",
  "megabyte",
  "megabytes",
  "gigabyte",
  "gigabytes",
  "terabyte",
  "terabytes",
  "tokens",
]);

const STAT_PHRASES_RE =
  /\b(?:pass\s+rate|error\s+rate|hit\s+rate|miss\s+rate|success\s+rate|failure\s+rate|drop\s+rate|burn\s+rate|sample\s+size|p\d{2})\b/gi;

const DOTTED_ABBREVIATION_RE =
  /\b(?:(?:[A-Za-z]\.){2,}|(?:etc|vs|approx|dept|impl|cfg|conf|req|resp|msg|env|repo|perf|auth|min|max|avg|misc|ref|info|proj|mgr|eng|doc|docs|spec|specs)\.)/gi;

const SLASH_ABBREVIATION_RE = /\b(?:w\/o?|b\/c|c\/o|n\/a|r\/w)\b/gi;

const ALLOWED_MIXED_CASE_PROPER_NOUNS = new Set([
  "JavaScript",
  "TypeScript",
  "GitHub",
  "GitLab",
  "macOS",
]);

const SHORTHAND_ABBREVIATIONS = new Set([
  "pr",
  "prs",
  "ci",
  "cd",
  "wip",
  "lgtm",
  "tbd",
  "tba",
  "eta",
  "eod",
  "fyi",
  "asap",
  "rfc",
  "adr",
  "prd",
  "poc",
  "mvp",
  "qa",
  "qe",
  "pm",
  "em",
  "sre",
  "devops",
  "infra",
  "impl",
  "cfg",
  "conf",
  "env",
  "envs",
  "repo",
  "repos",
  "dep",
  "deps",
  "pkg",
  "pkgs",
  "perf",
  "auth",
  "authn",
  "authz",
  "rbac",
  "sso",
  "jwt",
  "oauth",
  "rpc",
  "grpc",
  "trpc",
  "mcp",
  "lsp",
  "ast",
  "cli",
  "sdk",
  "api",
  "apis",
  "ui",
  "ux",
  "db",
  "dbs",
  "sql",
  "orm",
  "dto",
  "ddl",
  "dml",
  "oom",
  "cpu",
  "gpu",
  "ram",
  "mem",
  "io",
  "fs",
  "os",
  "vm",
  "k8s",
  "dns",
  "tls",
  "ssl",
  "http",
  "https",
  "ws",
  "wss",
  "tcp",
  "udp",
  "ssh",
  "vpn",
  "url",
  "urls",
  "uri",
  "json",
  "yaml",
  "yml",
  "toml",
  "xml",
  "html",
  "css",
  "dom",
  "ssr",
  "csr",
  "spa",
  "pwa",
  "cdn",
  "cors",
  "csrf",
  "xss",
  "cve",
  "sla",
  "slo",
  "sli",
  "kpi",
  "kpis",
  "okr",
  "okrs",
  "loc",
  "sloc",
  "diff",
  "diffs",
  "msg",
  "msgs",
  "req",
  "reqs",
  "res",
  "resp",
  "err",
  "errs",
  "ctx",
  "fn",
  "fns",
  "arg",
  "args",
  "param",
  "params",
  "opt",
  "opts",
  "var",
  "vars",
  "const",
  "val",
  "vals",
  "obj",
  "arr",
  "str",
  "num",
  "bool",
  "int",
  "tmp",
  "temp",
  "dir",
  "dirs",
  "doc",
  "docs",
  "spec",
  "specs",
  "ref",
  "refs",
  "rev",
  "sha",
  "uuid",
  "guid",
  "id",
  "ids",
  "pid",
  "uid",
  "gid",
  "tty",
  "pty",
  "stdin",
  "stdout",
  "stderr",
  "eof",
  "ack",
  "nack",
  "sync",
  "async",
  "prod",
  "stg",
  "dev",
  "devs",
  "uat",
  "kot",
  "llm",
  "llms",
  "ai",
  "ml",
  "nlp",
  "rag",
  "tpu",
  "npu",
  "todo",
  "todos",
  "fixme",
  "ooo",
  "pto",
  "wfh",
  "afk",
  "brb",
  "imo",
  "imho",
  "tldr",
  "aka",
  "misc",
  "info",
  "admin",
  "init",
  "exec",
  "eval",
  "proc",
  "util",
  "utils",
  "lib",
  "libs",
  "src",
  "dist",
  "bin",
  "mod",
  "mods",
  "sub",
  "subs",
  "pub",
  "notif",
  "notifs",
  "acct",
  "accts",
  "org",
  "orgs",
  "proj",
  "mgr",
  "eng",
  "fe",
  "be",
  "ops",
  "sec",
  "infosec",
  "netsec",
  "appsec",
  "dba",
  "dbas",
  "ok",
  "vs",
  "etc",
  "approx",
  "dept",
  "e2e",
  "i18n",
  "l10n",
  "a11y",
  "ms",
  "ns",
  "us",
  "kb",
  "mb",
  "gb",
  "tb",
  "sec",
  "secs",
  "min",
  "mins",
  "hr",
  "hrs",
]);

function stripEdgePunctuation(token: string): string {
  return token.replace(/^[^A-Za-z0-9_]+|[^A-Za-z0-9_]+$/g, "");
}

function uniqueTokens(tokens: ReadonlyArray<string>): ReadonlyArray<string> {
  return Array.from(new Set(tokens.map((t) => t.trim()).filter((t) => t.length > 0)));
}

function countSentences(text: string): number {
  const lines = text
    .split(/\r?\n+/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
  let total = 0;
  for (const line of lines) {
    const cleaned = line.replace(DOTTED_ABBREVIATION_RE, "ABBR");
    const parts = cleaned
      .split(/[.!?]+/)
      .map((part) => part.trim())
      .filter((part) => /[A-Za-z0-9]/.test(part));
    total += Math.max(parts.length, 1);
  }
  return total;
}

/**
 * Validates a Postbox compact summary against length, number, stat, and abbreviation limits.
 */
export function validateCompactMailboxSummary(raw: string): CompactSummaryValidationResult {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return {
      valid: false,
      sentenceCount: 0,
      wordCount: 0,
      violations: [
        {
          rule: "empty",
          message:
            "Summary cannot be empty. Provide a plain-English summary of up to 3 sentences and 30 words.",
          offendingTokens: [],
        },
      ],
    };
  }

  const normalized = trimmed.replace(/[ \t]+/g, " ");
  const rawTokens = normalized.split(/\s+/).filter((token) => token.length > 0);
  const wordCount = rawTokens.length;
  const sentenceCount = countSentences(normalized);
  const violations: CompactSummaryViolation[] = [];

  if (sentenceCount > MAX_COMPACT_SUMMARY_SENTENCES) {
    violations.push({
      rule: "max_sentences",
      message: `Summary has ${sentenceCount} sentences (maximum is ${MAX_COMPACT_SUMMARY_SENTENCES} sentences). Shorten it to at most ${MAX_COMPACT_SUMMARY_SENTENCES} plain sentences.`,
      offendingTokens: [],
    });
  }

  if (wordCount > MAX_COMPACT_SUMMARY_WORDS) {
    violations.push({
      rule: "max_words",
      message: `Summary has ${wordCount} words (maximum is ${MAX_COMPACT_SUMMARY_WORDS} words). Remove at least ${wordCount - MAX_COMPACT_SUMMARY_WORDS} word(s).`,
      offendingTokens: [],
    });
  }

  const numberTokens: string[] = [];
  const statTokens: string[] = [];
  const abbreviationTokens: string[] = [];

  for (const rawToken of rawTokens) {
    if (DIGIT_OR_FRACTION_RE.test(rawToken)) {
      numberTokens.push(rawToken);
    }
    if (STAT_SYMBOL_RE.test(rawToken) || RATIO_OR_DELTA_RE.test(rawToken)) {
      statTokens.push(rawToken);
    }

    const stripped = stripEdgePunctuation(rawToken);
    if (stripped.length === 0) continue;

    // Split hyphenated parts so words like "pass-rate" or "five-minute" or "CI-pipeline" are checked.
    const subtokens = stripped.split(/[-/]+/).filter((part) => part.length > 0);
    const lowerFull = stripped.toLowerCase();

    if (NUMBER_WORDS.has(lowerFull)) {
      numberTokens.push(stripped);
    }
    if (STAT_WORDS.has(lowerFull)) {
      statTokens.push(stripped);
    }

    if (stripped.includes("_")) {
      abbreviationTokens.push(stripped);
    }

    for (const part of subtokens) {
      const lower = part.toLowerCase();
      if (NUMBER_WORDS.has(lower)) {
        numberTokens.push(part);
      }
      if (STAT_WORDS.has(lower)) {
        statTokens.push(part);
      }
      if (/^[A-Z]{2,}$/.test(part)) {
        abbreviationTokens.push(part);
      } else if (!ALLOWED_MIXED_CASE_PROPER_NOUNS.has(part) && /[a-z][A-Z]/.test(part)) {
        abbreviationTokens.push(part);
      } else if (SHORTHAND_ABBREVIATIONS.has(lower)) {
        abbreviationTokens.push(part);
      }
    }
  }

  for (const match of normalized.matchAll(ONE_PLUS_UNIT_RE)) {
    numberTokens.push(match[0]);
  }
  for (const match of normalized.matchAll(STAT_PHRASES_RE)) {
    statTokens.push(match[0]);
  }
  for (const match of normalized.matchAll(DOTTED_ABBREVIATION_RE)) {
    abbreviationTokens.push(match[0]);
  }
  for (const match of normalized.matchAll(SLASH_ABBREVIATION_RE)) {
    abbreviationTokens.push(match[0]);
  }

  const dedupedNumbers = uniqueTokens(numberTokens);
  if (dedupedNumbers.length > 0) {
    violations.push({
      rule: "numbers",
      message: `Summary must NOT contain numbers or counts (found: ${dedupedNumbers.join(", ")}). Describe the topic qualitatively without digits or numeric counts.`,
      offendingTokens: dedupedNumbers,
    });
  }

  const dedupedStats = uniqueTokens(statTokens);
  if (dedupedStats.length > 0) {
    violations.push({
      rule: "stats",
      message: `Summary must NOT contain stats, percentages, ratios, or metrics (found: ${dedupedStats.join(", ")}). Remove statistical or measurement phrasing.`,
      offendingTokens: dedupedStats,
    });
  }

  const dedupedAbbreviations = uniqueTokens(abbreviationTokens);
  if (dedupedAbbreviations.length > 0) {
    violations.push({
      rule: "abbreviations",
      message: `Summary must NOT contain task-specific abbreviations or shorthand (found: ${dedupedAbbreviations.join(", ")}). Spell terms out in plain everyday English.`,
      offendingTokens: dedupedAbbreviations,
    });
  }

  if (violations.length > 0) {
    return {
      valid: false,
      sentenceCount,
      wordCount,
      violations,
    };
  }

  return {
    valid: true,
    normalized,
    sentenceCount,
    wordCount,
  };
}

export function formatCompactSummaryValidationError(
  result: Extract<CompactSummaryValidationResult, { readonly valid: false }>,
): string {
  const numbered = result.violations.map((v, index) => `(${index + 1}) ${v.message}`).join(" ");
  return `Compact summary rejected. Fix all violations and resubmit: ${numbered}`;
}
