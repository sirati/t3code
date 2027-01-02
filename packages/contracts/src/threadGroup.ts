import * as Schema from "effect/Schema";
import { TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ProjectIconOverride } from "./project.ts";

// A group is joined across environments by id. A name alone can collide on unrelated machines.
export const ThreadGroup = Schema.Struct({
  id: TrimmedNonEmptyString.check(Schema.isMaxLength(64), Schema.isPattern(/^[a-zA-Z0-9_-]+$/)),
  name: TrimmedNonEmptyString.check(Schema.isMaxLength(80), Schema.isPattern(/^[^\p{Cc}]+$/u)),
  icon: Schema.optional(ProjectIconOverride),
});
export type ThreadGroup = typeof ThreadGroup.Type;

const iconKey = (icon: ProjectIconOverride | undefined) =>
  icon === undefined
    ? ""
    : icon.kind === "emoji"
      ? `emoji:${icon.emoji}`
      : `${icon.kind}:${icon.kind === "lucide" ? icon.name : icon.text}:${icon.color}`;

export const sameThreadGroup = (
  a: ThreadGroup | null | undefined,
  b: ThreadGroup | null | undefined,
) => a?.id === b?.id && a?.name === b?.name && iconKey(a?.icon) === iconKey(b?.icon);
