import {
  formatActiveLocalModelBannerCopy,
  resolveActiveLocalModelBanner,
  type ActiveLocalModelBanner,
  type ResolveActiveLocalModelBannerInput,
} from "@t3tools/client-runtime/state/local-model-status";
import { mSource, useMessages } from "gt-react";
import { ClockIcon } from "lucide-react";

import type { MessageResolver } from "~/i18n/messages";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";

export function localModelQueueBannerItem(
  banner: ActiveLocalModelBanner | null,
  resolve: MessageResolver = mSource,
): ComposerBannerStackItem | null {
  if (banner === null) return null;
  const copy = formatActiveLocalModelBannerCopy(banner, resolve);
  return {
    id: `local-model-queue:${banner.provider}:${banner.modelName}`,
    variant: "warning",
    group: "environment",
    icon: <ClockIcon aria-hidden="true" />,
    title: copy.title,
    description: copy.description,
  };
}

export function useLocalModelQueueBannerItem(
  input: ResolveActiveLocalModelBannerInput,
  providedResolve?: MessageResolver,
): ComposerBannerStackItem | null {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const banner = resolveActiveLocalModelBanner(input);
  return localModelQueueBannerItem(banner, resolve);
}
