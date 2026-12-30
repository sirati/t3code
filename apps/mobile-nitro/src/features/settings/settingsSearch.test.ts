import { describe, expect, it } from "@effect/vitest";
import { mSource } from "gt-i18n";

import { filterSettingsSections } from "./settingsSearch.ts";

const sections = [
  {
    title: "Connections",
    rows: [
      { id: "environments", title: "Environments", terms: ["servers", "pair", "tailscale"] },
      { id: "connect", title: "T3 Connect", terms: ["sign in"] },
    ],
  },
  {
    rows: [
      { id: "appearance", title: "Appearance", terms: ["theme", "dark mode"] },
      { id: "voice", title: "Voice", terms: ["microphone", "transcription model"] },
    ],
  },
];

describe("filterSettingsSections", () => {
  it("finds a page by a setting it holds and drops empty sections", () => {
    const result = filterSettingsSections(sections, "dark mode", mSource);
    expect(result.map((section) => section.rows.map((row) => row.id))).toEqual([["appearance"]]);
    expect(result[0]?.title).toBeUndefined();
  });

  it("matches a section title", () => {
    const result = filterSettingsSections(sections, "connections", mSource);
    expect(result.flatMap((section) => section.rows.map((row) => row.id))).toEqual([
      "environments",
      "connect",
    ]);
  });

  it("matches emergency worker keywords under Threads", () => {
    const threadSections = [
      {
        title: "Agents",
        rows: [
          {
            id: "threads",
            title: "Threads",
            terms: [
              "emergency workers",
              "emergency escalation",
              "local ninfer",
              "gpu-switch",
              "ack timeout",
            ],
          },
        ],
      },
    ];
    for (const query of ["emergency workers", "local ninfer", "gpu-switch", "ack timeout"]) {
      expect(
        filterSettingsSections(threadSections, query, mSource).flatMap((section) =>
          section.rows.map((row) => row.id),
        ),
      ).toEqual(["threads"]);
    }
  });
});
