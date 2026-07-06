import { describe, it, expect, vi, beforeEach } from "vitest";

// Bonus tests: four edge cases the four gate tests don't cover, chosen, because each one catches a *plausible, specific* wrong fix — not just a restatement of the gate tests.

describe("attempts survive a hand-off failure", () => {
  it("reports the real revision count when the hand-off fails after revisions", async () => {
    const { generate } = await import("../lib/pipeline");
    // A fix for Bug 1 that hardcodes `attempts: 0` on hand-off failure would
    // pass the four gate tests (none of them combine revisions + hand-off failure) but silently lose real information a caller needs.
    const res = await generate({
      behavior: "ok",
      advanceToNextStage: async () => {
        throw new Error("next stage unreachable");
      },
      reviewPasses: (attempt) => attempt >= 2, // passes only after 2 revisions
    });
    expect(res.status).toBe("error");
    expect(res.attempts).toBe(2);
  });
});

describe("revision loop boundary", () => {
  it("succeeds when review passes on exactly the last allowed revision", async () => {
    const { generate, MAX_REVISIONS } = await import("../lib/pipeline");
    // Off-by-one bait: a loop bound with `<=` instead of `<` (or vice versa)
    // would flip this test's result relative to the "review never passes"
    // gate test, even though both look "bounded" at a glance
    const res = await generate({
      behavior: "ok",
      advanceToNextStage: async () => {
        /* succeeds */
      },
      reviewPasses: (attempt) => attempt === MAX_REVISIONS,
    });
    expect(res.status).toBe("ok");
    expect(res.attempts).toBe(MAX_REVISIONS);
  });
});

describe("concurrent runs don't share state", () => {
  it("keeps two simultaneous generate() calls' retry counters independent", async () => {
    const { generate } = await import("../lib/pipeline");
    // if the per-call retry counter were accidentally hoisted to module
    // scope (an easy mistake when "fixing retries" quickly), two pipelines
    // running for two different clients at the same time would corrupt each
    // other's attempt counts
    const [a, b] = await Promise.all([
      generate({
        behavior: "transient-429-twice",
        advanceToNextStage: async () => {
          /* succeeds */
        },
        reviewPasses: () => true,
      }),
      generate({
        behavior: "transient-429-twice",
        advanceToNextStage: async () => {
          /* succeeds */
        },
        reviewPasses: () => true,
      }),
    ]);
    expect(a.status).toBe("ok");
    expect(b.status).toBe("ok");
  });
});

describe("non-retryable stream errors fail fast", () => {
  beforeEach(() => {
    vi.resetModules();
  });

  it("does not burn the retry budget on an error that isn't a 429 or a truncation", async () => {
    // Module-mock the streaming client so we can inject a failure the real
    // mock never produces (e.g. an auth error) and check the retry loop's
    // *judgment*, not just its happy paths, so a naive "catch everything and
    // retry" fix which passes all four gate tests just as well as a
    // targeted fix would call this three times instead of one, masking a
    // non-recoverable failure behind pointless retries
    vi.doMock("../lib/anthropic-mock", async () => {
      const actual =
        await vi.importActual<typeof import("../lib/anthropic-mock")>(
          "../lib/anthropic-mock",
        );
      return { ...actual, mockStream: vi.fn().mockRejectedValue(new Error("unauthorized (401)")) };
    });

    const { generate } = await import("../lib/pipeline");
    const { mockStream } = await import("../lib/anthropic-mock");

    const res = await generate({
      behavior: "ok",
      advanceToNextStage: async () => {
        /* unreached */
      },
      reviewPasses: () => true,
    });

    expect(res.status).toBe("error");
    expect(mockStream).toHaveBeenCalledTimes(1);
  });
});
