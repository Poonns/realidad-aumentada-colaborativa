// These windows govern light only. Replay timestamps and trajectories belong to RecordedTimeline.
export const MAX_CLIENT_HALOS = 128;

export function activityBudget(count, light) {
  if (light) return { halos: 32, samples: 160, level: 0.65 };
  if (count >= 100_000) return { halos: 64, samples: 320, level: 0.82 };
  return { halos: MAX_CLIENT_HALOS, samples: 512, level: 1 };
}

export function activityStrength(age, duration) {
  if (age < 0 || age >= duration) return 0;
  return (1 - age / duration) ** 2;
}
