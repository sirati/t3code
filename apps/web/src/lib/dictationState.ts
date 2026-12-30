import type {
  DesktopDictationEndReply,
  DesktopDictationLiveTranscript,
  DesktopDictationSessionStatus,
  DesktopDictationVisualizationFrame,
} from "@t3tools/contracts/ipc";
import { createStore } from "zustand/vanilla";

export interface DictationSessionView {
  readonly session: string;
  readonly provider: string;
  readonly features: readonly string[];
  readonly targetId: string | null;
  readonly owned: boolean;
  readonly canMove: boolean;
  readonly moving: boolean;
  readonly ending: boolean;
  readonly endRejectedNotice: string | null;
  readonly phase: "capturing" | "processing" | "delivering";
  readonly status: DesktopDictationSessionStatus;
  readonly statusUpdatedAt: number;
  readonly liveTranscript: DesktopDictationLiveTranscript | null;
  readonly rendersLivePreviewInline: boolean;
  readonly visualizationSupported: boolean;
  readonly endIntentSupported: boolean;
}

export interface DictationVisualizationView {
  readonly level: number;
  readonly bands: readonly number[] | null;
  readonly sampleSeq: number;
}

export type DictationVisualizationFrame = DesktopDictationVisualizationFrame;

export type DictationDeliveryOutcome = "delivered" | "submitted" | "aborted";

export const dictationState = createStore<{
  connected: boolean;
  consumerFeatures: readonly string[];
  externalActive: boolean;
  claiming: boolean;
  sessions: readonly DictationSessionView[];
  visualization: Readonly<Record<string, DictationVisualizationView>>;
  start: ((element?: Element) => Promise<boolean>) | null;
  claim: ((element: Element) => Promise<boolean>) | null;
  move: ((session: string, element: Element) => Promise<boolean>) | null;
  end: ((session: string) => Promise<DesktopDictationEndReply>) | null;
  waitForDelivery: ((session: string) => Promise<DictationDeliveryOutcome>) | null;
  cancel: ((session: string) => void) | null;
}>(() => ({
  connected: false,
  consumerFeatures: [],
  externalActive: false,
  claiming: false,
  sessions: [],
  visualization: {},
  start: null,
  claim: null,
  move: null,
  end: null,
  waitForDelivery: null,
  cancel: null,
}));

export type DictationStateSnapshot = ReturnType<typeof dictationState.getState>;

export const dictationTargetIdForDraft = (draftKey: string) => `draft:${draftKey}`;

export const dictationTargetIdForCitation = (scope: string, citationKey: string) =>
  `citation:${JSON.stringify([scope, citationKey])}`;
