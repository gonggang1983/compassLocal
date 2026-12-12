if (process.env.NODE_ENV === "development") {
  const measure = performance.measure.bind(performance);

  // Next's bundled React can report RSC error/abort timings from before the
  // browser's time origin. Clamp those devtools timestamps before User Timing
  // throws; leave application measurements and valid React timings untouched.
  performance.measure = (name, options, endMark) => {
    if (name.startsWith("\u200b") && options && typeof options === "object") {
      const detail: { devtools?: { trackGroup?: string } } | undefined = options.detail;
      const { start, end } = options;
      if (
        detail?.devtools?.trackGroup === "Server Components ⚛" &&
        typeof start === "number" &&
        typeof end === "number" &&
        (start < 0 || end < 0)
      ) {
        return measure(name, { ...options, start: Math.max(0, start), end: Math.max(0, end) });
      }
    }
    return measure(name, options, endMark);
  };
}

export {};
