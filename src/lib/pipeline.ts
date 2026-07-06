import { extractJson } from "./extract-json";
import {
  mockStream,
  type MockBehavior,
  type MockState,
  type TransientError,
} from "./anthropic-mock";

export interface GenerateInput {
  /** Drives the mock streaming client (see anthropic-mock.ts). */
  behavior: MockBehavior;
  /** Hands the finished draft to the next pipeline stage. May reject. */
  advanceToNextStage: () => Promise<void>;
  /** Returns true once the draft passes review. Scripted by callers/tests. */
  reviewPasses: (attempt: number) => boolean;
}

export interface GenerateResult {
  status: "ok" | "error";
  attempts: number;
}

const MAX_REVISIONS = 3;
// Bug 2 & 3: a dropped stream (truncated JSON) or a transient rate-limit
// should not kill the run — retry the model call a bounded number of times.
const MAX_STREAM_ATTEMPTS = 3;

const TRUNCATED_STREAM_MESSAGE = "No fenced JSON block found";

/**
 * Only retry failures we actually know how to recover from: a rate limit
 * (429) or a stream that dropped mid-response (extractJson's "no closing
 * fence" signal). Anything else — a malformed JSON body, an auth failure, a
 * 5xx — is not something a blind retry fixes, and retrying it anyway would
 * just hide a real failure behind extra latency. So we let those fail fast
 * on the first attempt instead of burning the whole retry budget on them.
 */
function isRetryable(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  if ((err as TransientError).status === 429) return true;
  if (err.message === TRUNCATED_STREAM_MESSAGE) return true;
  return false;
}

/**
 * Streams a draft and extracts its JSON, retrying on the failures listed in
 * `isRetryable`. Throws the last error once attempts are exhausted, or
 * immediately if the error isn't one we consider recoverable.
 */
async function fetchDraft(
  input: Pick<GenerateInput, "behavior">,
  state: MockState,
): Promise<unknown> {
  let lastError: unknown;
  for (let i = 0; i < MAX_STREAM_ATTEMPTS; i++) {
    try {
      const text = await mockStream(input.behavior, state);
      return extractJson(text);
    } catch (err) {
      lastError = err;
      if (!isRetryable(err)) throw err;
    }
  }
  throw lastError;
}

/**
 * Runs one content-generation pass: stream a draft, extract it, revise until it
 * passes review, then hand off to the next stage.
 *
 * This is a faithful (stripped-down) reproduction of the real pipeline — and it
 * ships with three real bugs from that pipeline. Your job is to fix them so the
 * test suite passes. See the README for the symptoms. (Do not edit the tests.)
 */
export async function generate(input: GenerateInput): Promise<GenerateResult> {
  // Local to this call — two concurrent runs never share a call counter.
  const state: MockState = { calls: 0 };

  // Bug 2/3: the model call can fail transiently (rate limits) or return a
  // truncated stream. Retry a bounded number of times before giving up.
  try {
    await fetchDraft(input, state);
  } catch {
    return { status: "error", attempts: 0 };
  }

  // Revise until the draft passes review, bounded by MAX_REVISIONS.
  let attempt = 0;
  while (!input.reviewPasses(attempt) && attempt < MAX_REVISIONS) {
    attempt += 1;
  }

  if (!input.reviewPasses(attempt)) {
    // Review never passed within the allowed revisions — surface as an error
    // instead of silently reporting success.
    return { status: "error", attempts: attempt };
  }

  // Bug 1: a failed hand-off must surface as an error, not be swallowed.
  try {
    await input.advanceToNextStage();
  } catch {
    return { status: "error", attempts: attempt };
  }

  return { status: "ok", attempts: attempt };
}

export { MAX_REVISIONS };
