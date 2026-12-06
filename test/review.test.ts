import { expect, it } from "vitest";
import { parseReview } from "../src/pipeline/review.js";

it("accepts a final JSON verdict and rejects malformed or trailing output", () => {
  expect(parseReview('Review\n```json\n{"verdict":"APPROVE","findings":[]}\n```')).toEqual({
    verdict: "APPROVE",
    findings: [],
  });
  expect(parseReview('```json\n{"verdict":"APPROVE","findings":[]}\n```\nextra')).toBeUndefined();
  expect(parseReview('```json\n{"verdict":"UNKNOWN","findings":[]}\n```')).toBeUndefined();
});
