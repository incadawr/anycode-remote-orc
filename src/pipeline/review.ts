import { z } from "zod";

const schema = z.object({
  verdict: z.enum(["APPROVE", "CHANGES"]),
  findings: z.array(
    z.object({ severity: z.string(), file: z.string(), line: z.number().int().nonnegative(), text: z.string() }),
  ),
});
export type Review = z.infer<typeof schema>;
export function parseReview(answer: string): Review | undefined {
  const matches = [...answer.matchAll(/```json\s*\n([\s\S]*?)\n```/gi)];
  const match = matches.at(-1);
  if (!match || answer.slice(match.index! + match[0].length).trim()) return undefined;
  try {
    const result = schema.safeParse(JSON.parse(match[1]!));
    return result.success ? result.data : undefined;
  } catch {
    return undefined;
  }
}
