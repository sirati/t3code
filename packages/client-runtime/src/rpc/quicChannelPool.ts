import {
  QUIC_CHANNEL_IDLE_UNAFFILIATION_MS,
  QUIC_CHANNEL_PROACTIVE_CLAIM_MS,
  QUIC_CHAT_CHANNEL_POOL_BASE,
  QUIC_CHAT_CHANNEL_POOL_SIZE,
  QUIC_CHAT_PURPOSE_PRIORITIES,
  QUIC_GLOBAL_PURPOSE_PRIORITIES,
  type QuicChannelDispatch,
  type QuicChatChannelPurpose,
  type QuicGlobalChannelPurpose,
  type QuicRpcChannelAffiliation,
} from "@t3tools/contracts/quicTransport";

interface GlobalPurposeRange {
  readonly start: number;
  readonly count: number;
}

const GLOBAL_PURPOSE_RANGES: Readonly<Record<QuicGlobalChannelPurpose, GlobalPurposeRange>> = {
  control: { start: 0, count: 8 },
  config: { start: 8, count: 4 },
  shell: { start: 12, count: 6 },
  reads: { start: 18, count: 10 },
  telemetry: { start: 28, count: 4 },
};

interface GlobalChannelSlot {
  readonly channelId: number;
  readonly purpose: QuicGlobalChannelPurpose;
  opened: boolean;
  lastUsedAtMs: number;
  readonly inFlightRequestKeys: Set<string>;
}

interface ChatChannelSlot {
  readonly channelId: number;
  affiliation: { readonly threadId: string; readonly purpose: QuicChatChannelPurpose } | null;
  opened: boolean;
  lastUsedAtMs: number;
  readonly inFlightRequestKeys: Set<string>;
}

export interface QuicChannelPoolOptions {
  readonly poolSize?: number;
  readonly idleUnaffiliationMs?: number;
  readonly proactiveClaimMs?: number;
  readonly now?: () => number;
}

export interface QuicChannelPoolStats {
  readonly capacity: number;
  readonly opened: number;
  readonly affiliated: number;
  readonly inFlight: number;
  readonly claims: number;
  readonly lruEvictions: number;
  readonly idleExpiries: number;
}

function chatAffiliationKey(threadId: string, purpose: QuicChatChannelPurpose): string {
  return `${threadId}\0${purpose}`;
}

/**
 * Per-connection QUIC stream channel pool mapping RPC requests onto reserved global channels
 * (`0..31`) and lazily allocated, 30s-idle-expiring, LRU-evicted per-chat channels (`32..543`).
 */
export class QuicChannelPool {
  private readonly poolSize: number;
  private readonly idleUnaffiliationMs: number;
  private readonly proactiveClaimMs: number;
  private readonly now: () => number;

  private readonly globalSlotsById = new Map<number, GlobalChannelSlot>();
  private readonly globalSlotsByPurpose: Record<QuicGlobalChannelPurpose, Array<GlobalChannelSlot>>;
  private readonly chatSlots = new Map<number, ChatChannelSlot>();
  private readonly affiliationIndex = new Map<string, number>();
  private unallocatedNextId: number = QUIC_CHAT_CHANNEL_POOL_BASE;

  private claims = 0;
  private lruEvictions = 0;
  private idleExpiries = 0;

  constructor(options?: QuicChannelPoolOptions) {
    this.poolSize = Math.max(1, Math.min(options?.poolSize ?? QUIC_CHAT_CHANNEL_POOL_SIZE, 768));
    this.idleUnaffiliationMs = options?.idleUnaffiliationMs ?? QUIC_CHANNEL_IDLE_UNAFFILIATION_MS;
    this.proactiveClaimMs = options?.proactiveClaimMs ?? QUIC_CHANNEL_PROACTIVE_CLAIM_MS;
    this.now = options?.now ?? (() => 0);

    this.globalSlotsByPurpose = {
      control: [],
      config: [],
      shell: [],
      reads: [],
      telemetry: [],
    };
    for (const [purpose, range] of Object.entries(GLOBAL_PURPOSE_RANGES) as Array<
      [QuicGlobalChannelPurpose, GlobalPurposeRange]
    >) {
      for (let offset = 0; offset < range.count; offset++) {
        const channelId = range.start + offset;
        const slot: GlobalChannelSlot = {
          channelId,
          purpose,
          opened: false,
          lastUsedAtMs: 0,
          inFlightRequestKeys: new Set(),
        };
        this.globalSlotsById.set(channelId, slot);
        this.globalSlotsByPurpose[purpose].push(slot);
      }
    }
  }

  acquire(
    affiliation: QuicRpcChannelAffiliation,
    requestKey: string,
    nowMs: number = this.now(),
  ): QuicChannelDispatch {
    if (affiliation.scope === "global") {
      return this.acquireGlobal(affiliation.purpose, requestKey, nowMs);
    }
    return this.acquireChat(affiliation.threadId, affiliation.purpose, requestKey, nowMs);
  }

  private acquireGlobal(
    purpose: QuicGlobalChannelPurpose,
    requestKey: string,
    nowMs: number,
  ): QuicChannelDispatch {
    const slots = this.globalSlotsByPurpose[purpose];
    // Prefer an idle already-opened channel, then an unopened idle channel, then lowest in-flight.
    let chosen: GlobalChannelSlot | undefined;
    for (const slot of slots) {
      if (slot.inFlightRequestKeys.size === 0 && slot.opened) {
        chosen = slot;
        break;
      }
    }
    if (chosen === undefined) {
      for (const slot of slots) {
        if (slot.inFlightRequestKeys.size === 0) {
          chosen = slot;
          break;
        }
      }
    }
    if (chosen === undefined) {
      for (const slot of slots) {
        if (
          chosen === undefined ||
          slot.inFlightRequestKeys.size < chosen.inFlightRequestKeys.size ||
          (slot.inFlightRequestKeys.size === chosen.inFlightRequestKeys.size &&
            slot.lastUsedAtMs < chosen.lastUsedAtMs)
        ) {
          chosen = slot;
        }
      }
    }
    const slot = chosen!;
    const claim = !slot.opened;
    if (claim) {
      this.claims += 1;
    }
    slot.opened = true;
    slot.lastUsedAtMs = nowMs;
    slot.inFlightRequestKeys.add(requestKey);
    return {
      channelId: slot.channelId,
      scope: "global",
      purpose,
      claim,
      priority: QUIC_GLOBAL_PURPOSE_PRIORITIES[purpose],
    };
  }

  private acquireChat(
    threadId: string,
    purpose: QuicChatChannelPurpose,
    requestKey: string,
    nowMs: number,
  ): QuicChannelDispatch {
    const key = chatAffiliationKey(threadId, purpose);
    const priority = QUIC_CHAT_PURPOSE_PRIORITIES[purpose];

    // Step 1: Warm hit on existing affiliation.
    const warmId = this.affiliationIndex.get(key);
    if (warmId !== undefined) {
      const slot = this.chatSlots.get(warmId);
      if (slot !== undefined) {
        const idleMs = nowMs - slot.lastUsedAtMs;
        const expired = idleMs >= this.idleUnaffiliationMs;
        const claim = !slot.opened || expired || idleMs >= this.proactiveClaimMs;
        if (expired) {
          this.idleExpiries += 1;
        }
        if (claim) {
          this.claims += 1;
        }
        slot.opened = true;
        slot.lastUsedAtMs = nowMs;
        slot.inFlightRequestKeys.add(requestKey);
        return {
          channelId: slot.channelId,
          scope: "chat",
          purpose,
          threadId,
          claim,
          priority,
        };
      }
      this.affiliationIndex.delete(key);
    }

    // Step 2: Reuse an unaffiliated or >= 30s idle chat channel with inFlight === 0.
    let reusableIdle: ChatChannelSlot | undefined;
    for (const slot of this.chatSlots.values()) {
      if (slot.inFlightRequestKeys.size !== 0) continue;
      const isExpired =
        slot.affiliation === null || nowMs - slot.lastUsedAtMs >= this.idleUnaffiliationMs;
      if (!isExpired) continue;
      if (
        reusableIdle === undefined ||
        (slot.affiliation === null && reusableIdle.affiliation !== null) ||
        ((slot.affiliation === null) === (reusableIdle.affiliation === null) &&
          slot.lastUsedAtMs < reusableIdle.lastUsedAtMs)
      ) {
        reusableIdle = slot;
      }
    }
    if (reusableIdle !== undefined) {
      if (reusableIdle.affiliation !== null) {
        this.affiliationIndex.delete(
          chatAffiliationKey(reusableIdle.affiliation.threadId, reusableIdle.affiliation.purpose),
        );
        if (nowMs - reusableIdle.lastUsedAtMs >= this.idleUnaffiliationMs) {
          this.idleExpiries += 1;
        }
      }
      reusableIdle.affiliation = { threadId, purpose };
      reusableIdle.opened = true;
      reusableIdle.lastUsedAtMs = nowMs;
      reusableIdle.inFlightRequestKeys.add(requestKey);
      this.affiliationIndex.set(key, reusableIdle.channelId);
      this.claims += 1;
      return {
        channelId: reusableIdle.channelId,
        scope: "chat",
        purpose,
        threadId,
        claim: true,
        priority,
      };
    }

    // Step 3: Lazy-allocate a fresh chat channel within pool capacity.
    if (this.unallocatedNextId < QUIC_CHAT_CHANNEL_POOL_BASE + this.poolSize) {
      const channelId = this.unallocatedNextId++;
      const slot: ChatChannelSlot = {
        channelId,
        affiliation: { threadId, purpose },
        opened: true,
        lastUsedAtMs: nowMs,
        inFlightRequestKeys: new Set([requestKey]),
      };
      this.chatSlots.set(channelId, slot);
      this.affiliationIndex.set(key, channelId);
      this.claims += 1;
      return {
        channelId,
        scope: "chat",
        purpose,
        threadId,
        claim: true,
        priority,
      };
    }

    // Step 4: Pool exhausted -> LRU eviction of an idle channel (inFlight === 0).
    let lruIdle: ChatChannelSlot | undefined;
    for (const slot of this.chatSlots.values()) {
      if (slot.inFlightRequestKeys.size !== 0) continue;
      if (lruIdle === undefined || slot.lastUsedAtMs < lruIdle.lastUsedAtMs) {
        lruIdle = slot;
      }
    }
    if (lruIdle !== undefined) {
      return this.reclaimSlot(lruIdle, key, threadId, purpose, requestKey, nowMs, priority);
    }

    // Step 5: Emergency LRU eviction when all chat channels have in-flight requests.
    let emergency: ChatChannelSlot | undefined;
    for (const slot of this.chatSlots.values()) {
      if (emergency === undefined) {
        emergency = slot;
        continue;
      }
      if (slot.lastUsedAtMs < emergency.lastUsedAtMs) {
        emergency = slot;
        continue;
      }
      if (slot.lastUsedAtMs === emergency.lastUsedAtMs) {
        if (slot.inFlightRequestKeys.size < emergency.inFlightRequestKeys.size) {
          emergency = slot;
          continue;
        }
        if (slot.inFlightRequestKeys.size === emergency.inFlightRequestKeys.size) {
          const slotPrio =
            slot.affiliation !== null ? QUIC_CHAT_PURPOSE_PRIORITIES[slot.affiliation.purpose] : 0;
          const emergPrio =
            emergency.affiliation !== null
              ? QUIC_CHAT_PURPOSE_PRIORITIES[emergency.affiliation.purpose]
              : 0;
          if (slotPrio < emergPrio) {
            emergency = slot;
          }
        }
      }
    }
    return this.reclaimSlot(emergency!, key, threadId, purpose, requestKey, nowMs, priority);
  }

  private reclaimSlot(
    slot: ChatChannelSlot,
    newKey: string,
    threadId: string,
    purpose: QuicChatChannelPurpose,
    requestKey: string,
    nowMs: number,
    priority: number,
  ): QuicChannelDispatch {
    if (slot.affiliation !== null) {
      this.affiliationIndex.delete(
        chatAffiliationKey(slot.affiliation.threadId, slot.affiliation.purpose),
      );
    }
    slot.affiliation = { threadId, purpose };
    slot.opened = true;
    slot.lastUsedAtMs = nowMs;
    slot.inFlightRequestKeys.add(requestKey);
    this.affiliationIndex.set(newKey, slot.channelId);
    this.lruEvictions += 1;
    this.claims += 1;
    return {
      channelId: slot.channelId,
      scope: "chat",
      purpose,
      threadId,
      claim: true,
      priority,
    };
  }

  touch(channelId: number, nowMs: number = this.now()): void {
    const globalSlot = this.globalSlotsById.get(channelId);
    if (globalSlot !== undefined) {
      globalSlot.lastUsedAtMs = nowMs;
      return;
    }
    const chatSlot = this.chatSlots.get(channelId);
    if (chatSlot !== undefined) {
      chatSlot.lastUsedAtMs = nowMs;
    }
  }

  release(channelId: number, requestKey: string): void {
    const globalSlot = this.globalSlotsById.get(channelId);
    if (globalSlot !== undefined) {
      globalSlot.inFlightRequestKeys.delete(requestKey);
      return;
    }
    const chatSlot = this.chatSlots.get(channelId);
    if (chatSlot !== undefined) {
      chatSlot.inFlightRequestKeys.delete(requestKey);
    }
  }

  markUnaffiliated(channelId: number): void {
    const globalSlot = this.globalSlotsById.get(channelId);
    if (globalSlot !== undefined) {
      globalSlot.opened = false;
      return;
    }
    const chatSlot = this.chatSlots.get(channelId);
    if (chatSlot !== undefined) {
      if (chatSlot.affiliation !== null) {
        this.affiliationIndex.delete(
          chatAffiliationKey(chatSlot.affiliation.threadId, chatSlot.affiliation.purpose),
        );
        chatSlot.affiliation = null;
      }
    }
  }

  markStreamClosed(channelId: number): void {
    const globalSlot = this.globalSlotsById.get(channelId);
    if (globalSlot !== undefined) {
      globalSlot.opened = false;
      return;
    }
    const chatSlot = this.chatSlots.get(channelId);
    if (chatSlot !== undefined) {
      chatSlot.opened = false;
      if (chatSlot.affiliation !== null) {
        this.affiliationIndex.delete(
          chatAffiliationKey(chatSlot.affiliation.threadId, chatSlot.affiliation.purpose),
        );
        chatSlot.affiliation = null;
      }
    }
  }

  reset(): void {
    for (const slot of this.globalSlotsById.values()) {
      slot.opened = false;
      slot.lastUsedAtMs = 0;
      slot.inFlightRequestKeys.clear();
    }
    this.chatSlots.clear();
    this.affiliationIndex.clear();
    this.unallocatedNextId = QUIC_CHAT_CHANNEL_POOL_BASE;
  }

  snapshotStats(nowMs: number = this.now()): QuicChannelPoolStats {
    let opened = 0;
    let affiliated = 0;
    let inFlight = 0;
    for (const slot of this.chatSlots.values()) {
      if (slot.opened) opened += 1;
      if (slot.affiliation !== null && nowMs - slot.lastUsedAtMs < this.idleUnaffiliationMs) {
        affiliated += 1;
      }
      inFlight += slot.inFlightRequestKeys.size;
    }
    return {
      capacity: this.poolSize,
      opened,
      affiliated,
      inFlight,
      claims: this.claims,
      lruEvictions: this.lruEvictions,
      idleExpiries: this.idleExpiries,
    };
  }
}
