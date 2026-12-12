export const TRAIL_LEVELS = Object.freeze([128, 512, 1024, 2048, 4096, 8192, 16384, 32768]);
export const MAX_TRAILS = TRAIL_LEVELS.at(-1);
export const INITIAL_TRAILS = 2048;

const WINDOW_MS = 2000;
const RETRY_MS = 16_000;

export class TrailQuality {
  #level = TRAIL_LEVELS.indexOf(INITIAL_TRAILS);
  #manual = null;
  #period = null;
  #samples = [];
  #elapsed = 0;
  #demand = 0;
  #good = 0;
  #bad = 0;
  #cooldown = 0;

  get limit() { return this.#manual ?? TRAIL_LEVELS[this.#level]; }

  set choice(value) {
    const manual = Number(value);
    this.#manual = TRAIL_LEVELS.includes(manual) ? manual : null;
    this.resetWindow();
  }

  resetWindow() {
    this.#samples.length = 0;
    this.#elapsed = this.#demand = this.#good = this.#bad = 0;
  }

  // Usa la cadencia del navegador con poca carga y evalúa ventanas completas.
  frame(ms, drawn, demand) {
    if (this.#manual !== null || !Number.isFinite(ms) || ms <= 0) return false;
    if (ms > 1000) {
      this.resetWindow();
      return false;
    }
    this.#cooldown = Math.max(0, this.#cooldown - ms);
    this.#samples.push(ms);
    this.#elapsed += ms;
    if (demand) this.#demand += ms;
    if (this.#elapsed < WINDOW_MS) return false;

    const samples = this.#samples.sort((a, b) => a - b);
    const p20 = samples[Math.floor(0.2 * samples.length)];
    const p95 = samples[Math.ceil(0.95 * samples.length) - 1];
    const mean = this.#elapsed / samples.length;
    const busy = this.#demand >= this.#elapsed * 0.65;
    samples.length = 0;
    this.#elapsed = this.#demand = 0;
    if (drawn <= 16 && p95 <= p20 * 1.18) {
      this.#period = Math.min(this.#period ?? Infinity, Math.max(4, Math.min(34, p20)));
    }
    const target = this.#period ?? Math.min(1000 / 60, Math.max(4, p20));
    this.#bad = drawn > 0 && (p95 > target * 1.23 || mean > target * 1.13) ? this.#bad + 1 : 0;
    this.#good = busy && p95 <= target * 1.14 && mean <= target * 1.06 ? this.#good + 1 : 0;

    if (this.#bad >= 2 && this.#level > 0) {
      this.#level--;
      this.#cooldown = RETRY_MS;
    } else if (this.#good >= 3 && !this.#cooldown && this.#level + 1 < TRAIL_LEVELS.length) {
      this.#level++;
    } else {
      return false;
    }
    this.resetWindow();
    return true;
  }
}
