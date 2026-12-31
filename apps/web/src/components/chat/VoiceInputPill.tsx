import { memo, useEffect, useRef, type ReactNode } from "react";
import { useMediaQuery } from "~/hooks/useMediaQuery";
import { cn } from "~/lib/utils";

const WAVEFORM_BAR_COUNT = 24;
const WAVEFORM_BAR_IDS = Array.from({ length: WAVEFORM_BAR_COUNT }, (_, index) => String(index));
const WAVEFORM_REST_SCALE = 0.2;
const WAVEFORM_NOISE_FLOOR = 0.02;

export const VoiceWaveform = memo(function VoiceWaveform(props: {
  level: number;
  sampleSeq?: number;
}) {
  const prefersReducedMotion = useMediaQuery("(prefers-reduced-motion: reduce)");
  const barsRef = useRef<Array<HTMLSpanElement | null>>([]);
  const levelsRef = useRef(Array<number>(WAVEFORM_BAR_COUNT).fill(0));
  const settledAtRestRef = useRef(true);
  const renderedReducedMotionRef = useRef<boolean | null>(null);
  const lastSampleSeqRef = useRef<number | undefined>(undefined);
  const lastLevelRef = useRef<number>(0);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- updates native waveform bar styles when microphone levels arrive
  useEffect(() => {
    const seqChanged =
      props.sampleSeq !== undefined && props.sampleSeq !== lastSampleSeqRef.current;
    const levelChanged = props.level !== lastLevelRef.current;
    lastSampleSeqRef.current = props.sampleSeq;
    lastLevelRef.current = props.level;

    if (prefersReducedMotion) {
      if (renderedReducedMotionRef.current === true) return;
      for (const bar of barsRef.current) {
        if (!bar) continue;
        bar.style.opacity = "0.35";
        bar.style.transform = "scaleY(0.4)";
      }
      renderedReducedMotionRef.current = true;
      return;
    }

    const clamped = Number.isFinite(props.level) ? Math.max(0, Math.min(1, props.level)) : 0;
    const normalizedLevel = clamped < WAVEFORM_NOISE_FLOOR ? 0 : clamped;
    const isInitialPaint = renderedReducedMotionRef.current === null;
    const returningFromReducedMotion = renderedReducedMotionRef.current === true;

    if (
      normalizedLevel === 0 &&
      settledAtRestRef.current &&
      !isInitialPaint &&
      !returningFromReducedMotion
    ) {
      return;
    }

    const levels = levelsRef.current;
    if (isInitialPaint || seqChanged || levelChanged) {
      levels.copyWithin(0, 1);
      levels[levels.length - 1] = normalizedLevel;
    }

    let allSilent = true;
    for (let index = 0; index < levels.length; index += 1) {
      const level = levels[index] ?? 0;
      if (level > 0) allSilent = false;
      const bar = barsRef.current[index];
      if (!bar) continue;
      bar.style.opacity = String(0.3 + level * 0.55);
      bar.style.transform = `scaleY(${Math.max(WAVEFORM_REST_SCALE, level)})`;
    }
    settledAtRestRef.current = allSilent;
    renderedReducedMotionRef.current = false;
  }, [prefersReducedMotion, props.level, props.sampleSeq]);

  return (
    <div
      aria-hidden
      className="flex h-4 min-w-0 flex-1 items-center justify-end gap-0.5 overflow-hidden"
    >
      {WAVEFORM_BAR_IDS.map((id, index) => (
        <span
          key={id}
          ref={(bar) => {
            barsRef.current[index] = bar;
          }}
          className="h-full w-0.5 shrink-0 origin-center rounded-full bg-foreground transition-[transform,opacity] duration-100 ease-out motion-reduce:transition-none"
          style={{
            opacity: prefersReducedMotion ? 0.35 : 0.3,
            transform: `scaleY(${prefersReducedMotion ? 0.4 : WAVEFORM_REST_SCALE})`,
          }}
        />
      ))}
    </div>
  );
});

/**
 * The voice level capsule's surface, shared by the meter above the composer and the window-wide
 * indicator: an opaque tint of the text color over the background, a hairline edge and a soft
 * shadow, so it reads the same in every theme.
 */
export const VOICE_LEVEL_PILL_SURFACE =
  "bg-[color-mix(in_srgb,var(--foreground)_4.6%,var(--background))] text-foreground shadow-[inset_0_0_0_1px_color-mix(in_srgb,var(--foreground)_10%,transparent),0_2px_8px_#0001]";

/**
 * The capsule's level row: bars that taper toward its round ends and fade out just before them,
 * growing in once when it appears. Pair with `fadeEdges="symmetric"` and a width.
 */
export const VOICE_LEVEL_PILL_METER =
  "h-[22px] shrink-0 [mask-image:linear-gradient(90deg,transparent,#000_15%,#000_85%,transparent)] motion-safe:animate-voice-level-in";

/**
 * The capsule every dictation state renders in. Its height matches the composer's send button
 * or the `xs` buttons in text-field action rows.
 */
export function VoiceInputPill({
  children,
  tone = "default",
  size = "default",
}: {
  children: ReactNode;
  tone?: "default" | "error";
  size?: "default" | "compact" | undefined;
}) {
  return (
    <div
      data-slot="voice-input-pill"
      className={cn(
        "flex min-w-0 items-center gap-1.5 rounded-full p-0.5 ring-1 ring-inset",
        size === "compact"
          ? // Phones give the capsule its own row so the field's buttons stay together below it.
            "h-7 max-sm:order-first max-sm:basis-full sm:h-6"
          : "h-9 max-w-fit grow-[1.5] basis-0 sm:h-8",
        tone === "error"
          ? "bg-destructive/6 text-destructive ring-destructive/24"
          : "bg-muted/48 ring-border",
      )}
    >
      {children}
    </div>
  );
}
