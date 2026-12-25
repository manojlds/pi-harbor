/** The longest delay `setTimeout` takes; a longer one would fire at once. */
const LONGEST = 2 ** 31 - 1;

/**
 * Run `due` once the clock has reached `at`, never before: a timer can fire a moment early, and a Harness resumed
 * before its sleep is over says nothing new, so nothing would wake it again. Returns the function that cancels it.
 */
export function alarmAt(at: number, due: () => void, clock = { now: () => Date.now(), setTimeout: (run: () => void, ms: number) => setTimeout(run, ms) }): () => void {
	let timer: ReturnType<typeof setTimeout>;
	const arm = () => {
		timer = clock.setTimeout(() => (clock.now() >= at ? due() : arm()), Math.min(LONGEST, Math.max(0, Math.ceil(at - clock.now()))));
	};
	arm();
	return () => clearTimeout(timer);
}
