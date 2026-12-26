export interface DictationLiveTranscriptMergeInput {
  readonly baseProviderText: string;
  readonly currentUserText: string;
  readonly nextProviderText: string;
  readonly providerAckedEdit?: boolean | undefined;
}

export interface DictationLiveTranscriptReconcileInput extends DictationLiveTranscriptMergeInput {
  readonly nextStableLength?: number | undefined;
}

export interface DictationLiveTranscriptReconcileResult {
  readonly text: string;
  readonly stableLength: number;
}

export interface TextPatch {
  readonly start: number;
  readonly end: number;
  readonly replacement: string;
}

interface Token {
  readonly text: string;
  readonly start: number;
  readonly end: number;
  readonly isWord: boolean;
}

interface EditHunk {
  readonly baseStart: number;
  readonly baseEnd: number;
  readonly targetStart: number;
  readonly targetEnd: number;
  readonly text: string;
}

const TOKEN_RE = /[\p{L}\p{N}_]+|[ \t]+|\n|[^\p{L}\p{N}_\s]/gu;
const WORD_TOKEN_RE = /^[\p{L}\p{N}_]/u;
const MAX_LCS_TOKENS = 384;

const isHighSurrogate = (code: number) => code >= 0xd800 && code <= 0xdbff;
const isLowSurrogate = (code: number) => code >= 0xdc00 && code <= 0xdfff;

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function tokenize(text: string): Token[] {
  const tokens: Token[] = [];
  for (const match of text.matchAll(TOKEN_RE)) {
    const value = match[0];
    const start = match.index;
    tokens.push({
      text: value,
      start,
      end: start + value.length,
      isWord: WORD_TOKEN_RE.test(value),
    });
  }
  return tokens;
}

/**
 * Computes a single minimal surrogate-safe replacement patch transforming `before` into `after`,
 * or `null` when both strings are identical.
 */
export function computeMinimalTextPatch(before: string, after: string): TextPatch | null {
  if (before === after) return null;
  const shared = Math.min(before.length, after.length);
  let prefix = 0;
  while (prefix < shared && before.charCodeAt(prefix) === after.charCodeAt(prefix)) {
    prefix += 1;
  }
  if (prefix > 0 && isHighSurrogate(before.charCodeAt(prefix - 1))) {
    prefix -= 1;
  }

  let suffix = 0;
  const maxSuffix = shared - prefix;
  while (
    suffix < maxSuffix &&
    before.charCodeAt(before.length - 1 - suffix) === after.charCodeAt(after.length - 1 - suffix)
  ) {
    suffix += 1;
  }
  if (suffix > 0 && isLowSurrogate(before.charCodeAt(before.length - suffix))) {
    suffix -= 1;
  }

  return {
    start: prefix,
    end: before.length - suffix,
    replacement: after.slice(prefix, after.length - suffix),
  };
}

function diffToHunks(base: string, target: string): EditHunk[] {
  if (base === target) return [];
  const baseTokens = tokenize(base);
  const targetTokens = tokenize(target);

  let prefix = 0;
  const minLen = Math.min(baseTokens.length, targetTokens.length);
  while (prefix < minLen && baseTokens[prefix]!.text === targetTokens[prefix]!.text) {
    prefix += 1;
  }

  let suffix = 0;
  const maxSuffix = minLen - prefix;
  while (
    suffix < maxSuffix &&
    baseTokens[baseTokens.length - 1 - suffix]!.text ===
      targetTokens[targetTokens.length - 1 - suffix]!.text
  ) {
    suffix += 1;
  }

  const midBase = baseTokens.slice(prefix, baseTokens.length - suffix);
  const midTarget = targetTokens.slice(prefix, targetTokens.length - suffix);

  if (midBase.length === 0 && midTarget.length === 0) return [];

  const midBaseStart =
    midBase.length > 0 ? midBase[0]!.start : prefix > 0 ? baseTokens[prefix - 1]!.end : 0;
  const midBaseEnd = midBase.length > 0 ? midBase[midBase.length - 1]!.end : midBaseStart;
  const midTargetStart =
    midTarget.length > 0 ? midTarget[0]!.start : prefix > 0 ? targetTokens[prefix - 1]!.end : 0;
  const midTargetEnd = midTarget.length > 0 ? midTarget[midTarget.length - 1]!.end : midTargetStart;

  if (midBase.length === 0 || midTarget.length === 0) {
    return [
      {
        baseStart: midBaseStart,
        baseEnd: midBaseEnd,
        targetStart: midTargetStart,
        targetEnd: midTargetEnd,
        text: target.slice(midTargetStart, midTargetEnd),
      },
    ];
  }

  // Bound DP table size so unusually long dictations degrade smoothly to a single span diff.
  if (midBase.length > MAX_LCS_TOKENS || midTarget.length > MAX_LCS_TOKENS) {
    const patch = computeMinimalTextPatch(base, target);
    if (!patch) return [];
    const targetEnd = patch.start + patch.replacement.length;
    return [
      {
        baseStart: patch.start,
        baseEnd: patch.end,
        targetStart: patch.start,
        targetEnd,
        text: patch.replacement,
      },
    ];
  }

  const m = midBase.length;
  const n = midTarget.length;
  const cols = n + 1;
  const dp = new Uint16Array((m + 1) * cols);

  for (let i = m - 1; i >= 0; i -= 1) {
    const bText = midBase[i]!.text;
    const row = i * cols;
    const nextRow = (i + 1) * cols;
    for (let j = n - 1; j >= 0; j -= 1) {
      if (bText === midTarget[j]!.text) {
        dp[row + j] = dp[nextRow + j + 1]! + 1;
      } else {
        const down = dp[nextRow + j]!;
        const right = dp[row + j + 1]!;
        dp[row + j] = down >= right ? down : right;
      }
    }
  }

  const matches: Array<{ baseIdx: number; targetIdx: number }> = [];
  let i = 0;
  let j = 0;
  while (i < m && j < n) {
    if (midBase[i]!.text === midTarget[j]!.text) {
      matches.push({ baseIdx: i, targetIdx: j });
      i += 1;
      j += 1;
    } else if (dp[(i + 1) * cols + j]! >= dp[i * cols + j + 1]!) {
      i += 1;
    } else {
      j += 1;
    }
  }

  const hunks: EditHunk[] = [];
  let bCursor = 0;
  let tCursor = 0;

  const pushGap = (bEndIdx: number, tEndIdx: number) => {
    if (bCursor === bEndIdx && tCursor === tEndIdx) return;
    const baseStart = bCursor < m ? midBase[bCursor]!.start : midBaseEnd;
    const baseEnd = bEndIdx > bCursor ? midBase[bEndIdx - 1]!.end : baseStart;
    const targetStart = tCursor < n ? midTarget[tCursor]!.start : midTargetEnd;
    const targetEnd = tEndIdx > tCursor ? midTarget[tEndIdx - 1]!.end : targetStart;
    hunks.push({
      baseStart,
      baseEnd,
      targetStart,
      targetEnd,
      text: target.slice(targetStart, targetEnd),
    });
  };

  for (const match of matches) {
    pushGap(match.baseIdx, match.targetIdx);
    bCursor = match.baseIdx + 1;
    tCursor = match.targetIdx + 1;
  }
  pushGap(m, n);

  return hunks;
}

function applyHunksToSlice(
  base: string,
  sliceStart: number,
  sliceEnd: number,
  hunks: readonly EditHunk[],
): string {
  let out = "";
  let cursor = sliceStart;
  for (const hunk of hunks) {
    if (hunk.baseStart > cursor) {
      out += base.slice(cursor, hunk.baseStart);
    }
    out += hunk.text;
    cursor = hunk.baseEnd;
  }
  if (cursor < sliceEnd) {
    out += base.slice(cursor, sliceEnd);
  }
  return out;
}

function extractTrailingContinuation(baseSlice: string, providerSlice: string): string {
  const baseWords = tokenize(baseSlice).filter((token) => token.isWord).length;
  if (baseWords === 0) return "";
  const providerTokens = tokenize(providerSlice);
  let seenWords = 0;
  for (const token of providerTokens) {
    if (!token.isWord) continue;
    seenWords += 1;
    if (seenWords === baseWords) {
      return providerSlice.slice(token.end);
    }
  }
  return "";
}

function resolveConflictSlice(
  baseSlice: string,
  userSlice: string,
  providerSlice: string,
  atBaseEnd: boolean,
  outputSoFar: string,
): string {
  if (userSlice === providerSlice) return userSlice;
  if (userSlice.length > 0 && providerSlice.startsWith(userSlice)) {
    return providerSlice;
  }
  if (providerSlice.length > 0 && userSlice.startsWith(providerSlice)) {
    return userSlice;
  }

  // Refine single-token or subword overlaps only when at least one unchanged character separates
  // the two edits (e.g. user capitalizes the start of a word while the provider finishes its tail).
  const userChar = computeMinimalTextPatch(baseSlice, userSlice);
  const provChar = computeMinimalTextPatch(baseSlice, providerSlice);
  if (userChar && provChar) {
    if (userChar.end < provChar.start) {
      return (
        baseSlice.slice(0, userChar.start) +
        userChar.replacement +
        baseSlice.slice(userChar.end, provChar.start) +
        provChar.replacement +
        baseSlice.slice(provChar.end)
      );
    }
    if (provChar.end < userChar.start) {
      return (
        baseSlice.slice(0, provChar.start) +
        provChar.replacement +
        baseSlice.slice(provChar.end, userChar.start) +
        userChar.replacement +
        baseSlice.slice(userChar.end)
      );
    }
  }

  if (atBaseEnd && baseSlice.length > 0) {
    let trailing = extractTrailingContinuation(baseSlice, providerSlice);
    if (trailing.length > 0) {
      if (
        userSlice.length === 0 &&
        trailing.startsWith(" ") &&
        (outputSoFar.length === 0 || /\s$/.test(outputSoFar))
      ) {
        trailing = trailing.slice(1);
      }
      return userSlice + trailing;
    }
  }

  return userSlice;
}

function hunksOverlap(a: EditHunk, b: EditHunk): boolean {
  if (a.baseStart === a.baseEnd && b.baseStart === b.baseEnd) {
    return a.baseStart === b.baseStart;
  }
  return a.baseStart < b.baseEnd && b.baseStart < a.baseEnd;
}

function mapNextStableContribution(
  nextSegStart: number,
  nextSegEnd: number,
  outLen: number,
  nextStableLength: number,
): number {
  if (nextStableLength <= nextSegStart) return 0;
  if (nextStableLength >= nextSegEnd) return outLen;
  return clamp(nextStableLength - nextSegStart, 0, outLen);
}

/**
 * Reconciles a streaming provider update (or final transcript) against concurrent manual user
 * edits in the live transcript span, returning both the merged text and the mapped `stableLength`.
 */
export function reconcileLiveTranscriptUpdate(
  input: DictationLiveTranscriptReconcileInput,
): DictationLiveTranscriptReconcileResult {
  const { baseProviderText: base, currentUserText: user, nextProviderText: next } = input;
  const nextStableLength = clamp(input.nextStableLength ?? next.length, 0, next.length);

  if (input.providerAckedEdit || user === base || user === next) {
    return { text: next, stableLength: nextStableLength };
  }

  const userHunks = diffToHunks(base, user);
  const provHunks = diffToHunks(base, next);

  let out = "";
  let outStableLength = 0;
  let baseCursor = 0;
  let nextCursor = 0;
  let ui = 0;
  let pi = 0;
  let lastUserHunkEndAtBase = -1;

  const emitUnchanged = (upToBase: number) => {
    if (upToBase <= baseCursor) return;
    const seg = base.slice(baseCursor, upToBase);
    const segEndNext = nextCursor + seg.length;
    outStableLength += mapNextStableContribution(
      nextCursor,
      segEndNext,
      seg.length,
      nextStableLength,
    );
    out += seg;
    baseCursor = upToBase;
    nextCursor = segEndNext;
  };

  while (ui < userHunks.length || pi < provHunks.length) {
    const u = userHunks[ui];
    const p = provHunks[pi];

    if (u && (!p || (u.baseEnd <= p.baseStart && !hunksOverlap(u, p)))) {
      emitUnchanged(u.baseStart);
      const consumedBaseLen = u.baseEnd - u.baseStart;
      const segEndNext = nextCursor + consumedBaseLen;
      outStableLength += mapNextStableContribution(
        nextCursor,
        segEndNext,
        u.text.length,
        nextStableLength,
      );
      out += u.text;
      baseCursor = u.baseEnd;
      nextCursor = segEndNext;
      lastUserHunkEndAtBase = u.baseEnd;
      ui += 1;
      continue;
    }

    if (p && (!u || (p.baseEnd <= u.baseStart && !hunksOverlap(u, p)))) {
      emitUnchanged(p.baseStart);
      let provText = p.text;
      if (
        p.baseStart === p.baseEnd &&
        lastUserHunkEndAtBase === p.baseStart &&
        provText.startsWith(" ") &&
        /[ \t]$/.test(out)
      ) {
        provText = provText.slice(1);
      }
      outStableLength += mapNextStableContribution(
        p.targetStart,
        p.targetEnd,
        provText.length,
        nextStableLength,
      );
      out += provText;
      baseCursor = p.baseEnd;
      nextCursor = p.targetEnd;
      pi += 1;
      continue;
    }

    // Overlapping cluster (including two pure insertions at the same base offset).
    const clusterStart = Math.min(u!.baseStart, p!.baseStart);
    let clusterEnd = Math.max(u!.baseEnd, p!.baseEnd);
    const clusterUser: EditHunk[] = [];
    const clusterProv: EditHunk[] = [];

    let expanded = true;
    while (expanded) {
      expanded = false;
      while (ui < userHunks.length) {
        const candidate = userHunks[ui]!;
        if (
          candidate.baseStart < clusterEnd ||
          (candidate.baseStart === clusterEnd && candidate.baseStart === candidate.baseEnd)
        ) {
          clusterUser.push(candidate);
          clusterEnd = Math.max(clusterEnd, candidate.baseEnd);
          ui += 1;
          expanded = true;
        } else {
          break;
        }
      }
      while (pi < provHunks.length) {
        const candidate = provHunks[pi]!;
        if (
          candidate.baseStart < clusterEnd ||
          (candidate.baseStart === clusterEnd && candidate.baseStart === candidate.baseEnd)
        ) {
          clusterProv.push(candidate);
          clusterEnd = Math.max(clusterEnd, candidate.baseEnd);
          pi += 1;
          expanded = true;
        } else {
          break;
        }
      }
    }

    emitUnchanged(clusterStart);

    const baseSlice = base.slice(clusterStart, clusterEnd);
    const userSlice = applyHunksToSlice(base, clusterStart, clusterEnd, clusterUser);
    const provSlice = applyHunksToSlice(base, clusterStart, clusterEnd, clusterProv);
    const segStartNext = nextCursor;
    const segEndNext = segStartNext + provSlice.length;

    let mergedSlice: string;
    if (clusterStart === clusterEnd) {
      // Both sides inserted at the exact same point in `base`.
      if (userSlice === provSlice) mergedSlice = userSlice;
      else if (provSlice.startsWith(userSlice)) mergedSlice = provSlice;
      else if (userSlice.startsWith(provSlice)) mergedSlice = userSlice;
      else mergedSlice = userSlice + provSlice;
    } else {
      mergedSlice = resolveConflictSlice(
        baseSlice,
        userSlice,
        provSlice,
        clusterEnd === base.length,
        out,
      );
    }

    outStableLength += mapNextStableContribution(
      segStartNext,
      segEndNext,
      mergedSlice.length,
      nextStableLength,
    );
    out += mergedSlice;
    baseCursor = clusterEnd;
    nextCursor = segEndNext;
  }

  emitUnchanged(base.length);

  return {
    text: out,
    stableLength: clamp(outStableLength, 0, out.length),
  };
}

/**
 * 3-way merges a provider transcript update against concurrent local edits in the live transcript.
 */
export function mergeLiveTranscriptUpdate(input: DictationLiveTranscriptMergeInput): string {
  return reconcileLiveTranscriptUpdate(input).text;
}
