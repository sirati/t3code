import { createStore } from "zustand/vanilla";

export interface DictationSessionView {
  session: string;
  provider: string;
  targetId: string | null;
  canMove: boolean;
  moving: boolean;
  phase: "recording" | "processing" | "delivering";
  levelSupported: boolean;
}

export interface DictationAudioView {
  level: number | null;
  spectrum: readonly number[] | null;
}

export const dictationState = createStore<{
  sessions: readonly DictationSessionView[];
  audio: Readonly<Record<string, DictationAudioView>>;
  move: ((session: string, element: Element) => Promise<boolean>) | null;
  cancel: ((session: string) => void) | null;
}>(() => ({ sessions: [], audio: {}, move: null, cancel: null }));

export const dictationTargetIdForDraft = (draftKey: string) => `draft:${draftKey}`;

export const dictationTargetIdForCitation = (scope: string, citationKey: string) =>
  `citation:${JSON.stringify([scope, citationKey])}`;
