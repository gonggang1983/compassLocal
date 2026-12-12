import { afterEach, expect, it, vi } from "vitest";

const component = "\u200bHome";
const detail = { devtools: { trackGroup: "Server Components ⚛" } };

async function loadInstrumentation(env: "development" | "production") {
  vi.resetModules();
  vi.stubEnv("NODE_ENV", env);
  const measure = vi.fn<Performance["measure"]>();
  const browserPerformance = { measure, now: performance.now.bind(performance) };
  vi.stubGlobal("performance", browserPerformance);
  await import("../src/instrumentation-client");
  return { measure, performance: browserPerformance };
}

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

it("clamps negative React Server Component timestamps in development", async () => {
  const { measure, performance } = await loadInstrumentation("development");
  performance.measure(component, { start: 0, end: -10, detail });
  expect(measure).toHaveBeenCalledWith(component, { start: 0, end: 0, detail });
});

it("passes through valid React timings and ordinary User Timing calls", async () => {
  const { measure, performance } = await loadInstrumentation("development");
  const valid = { start: 2, end: 10, detail };
  const app = { start: 0, end: -10 };
  performance.measure(component, valid);
  performance.measure("app", app);
  performance.measure("navigation", "start", "end");
  expect(measure).toHaveBeenNthCalledWith(1, component, valid, undefined);
  expect(measure).toHaveBeenNthCalledWith(2, "app", app, undefined);
  expect(measure).toHaveBeenNthCalledWith(3, "navigation", "start", "end");
});

it("does not replace the Performance API in production", async () => {
  const { measure, performance } = await loadInstrumentation("production");
  expect(performance.measure).toBe(measure);
});
