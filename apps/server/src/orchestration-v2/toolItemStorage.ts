import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { MCP_APP_OUTPUT_KEY } from "@t3tools/shared/mcpApp";
import { readToolOutputImage } from "@t3tools/shared/toolOutput";
import * as Predicate from "effect/Predicate";

/** `compactDynamicToolOutput` parses results up to this size, so a shorter one must stay valid JSON. */
const MAX_STORED_TEXT_LENGTH = 128 * 1024;
const REMOVED_MARKER_LENGTH = 64;
const MAX_DEPTH = 32;

/** Keeps both ends: a command's verdict is last. The result fits `max`, so capping twice is a no-op. */
function keepEnds(text: string, max: number): string {
  if (text.length <= max) return text;
  const side = Math.floor((max - REMOVED_MARKER_LENGTH) / 2);
  const head = text.slice(0, side).replace(/[\uD800-\uDBFF]$/u, "");
  const tail = text.slice(-side).replace(/^[\uDC00-\uDFFF]/u, "");
  return `${head}\n[${text.length - head.length - tail.length} characters removed]\n${tail}`;
}

/** Caps each string inside a tool value and keeps its JSON shape. Half an image is useless, so images stay whole. */
function capStrings(value: unknown, max: number, depth = 0): unknown {
  if (depth > MAX_DEPTH) return value;
  if (typeof value === "string") return keepEnds(value, max);
  if (Array.isArray(value)) {
    const capped = value.map((entry) => capStrings(entry, max, depth + 1));
    return capped.some((entry, index) => entry !== value[index]) ? capped : value;
  }
  if (!Predicate.isObject(value) || readToolOutputImage(value) !== null) return value;
  const entries = Object.entries(value);
  const capped = entries.map(([key, entry]) => [key, capStrings(entry, max, depth + 1)] as const);
  return capped.some(([, entry], index) => entry !== entries[index]![1])
    ? Object.fromEntries(capped)
    : value;
}

/** Bounds what one tool call can add to the database. */
export function capToolItemForStorage(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  switch (item.type) {
    case "command_execution": {
      const input = keepEnds(item.input, MAX_STORED_TEXT_LENGTH);
      const output =
        item.output === undefined ? undefined : keepEnds(item.output, MAX_STORED_TEXT_LENGTH);
      return input === item.input && output === item.output
        ? item
        : { ...item, input, ...(output === undefined ? {} : { output }) };
    }
    case "dynamic_tool": {
      // An MCP app's frame receives its call's exact arguments and result.
      if (Predicate.hasProperty(item.output, MCP_APP_OUTPUT_KEY)) return item;
      const input = capStrings(item.input, MAX_STORED_TEXT_LENGTH);
      const output = capStrings(item.output, MAX_STORED_TEXT_LENGTH);
      return input === item.input && output === item.output ? item : { ...item, input, output };
    }
    default:
      return item;
  }
}
