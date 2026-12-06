import type { Clock } from "../util/clock.js";

/** Run scheduler ticks only while the configured window is open. */
export async function runWindow(
  clock: Clock,
  deadline: number,
  tick: () => Promise<boolean>,
): Promise<"deadline" | "idle"> {
  while (clock.now() < deadline) if (!(await tick())) return "idle";
  return "deadline";
}
