import { expect, it } from "vitest";
import { alarmAt } from "../src/alarm.ts";

/** Timers that fire `early` ms before they should. */
function clock(early: number) {
	let time = 0;
	const waits: number[] = [];
	const due: (() => void)[] = [];
	return {
		waits,
		now: () => time,
		setTimeout: (run: () => void, ms: number) => {
			waits.push(ms);
			due.push(() => {
				time += Math.max(1, ms - early);
				run();
			});
			return 0 as unknown as ReturnType<typeof setTimeout>;
		},
		fire: () => due.shift()?.(),
	};
}

it("waits again when its timer fires early, and rings once", () => {
	const time = clock(1);
	let rung = 0;
	alarmAt(1000, () => void rung++, time);
	time.fire();
	expect([time.now(), rung]).toEqual([999, 0]);
	time.fire();
	expect([time.now(), rung]).toEqual([1000, 1]);
	expect(time.waits).toEqual([1000, 1]);
});

it("waits out a sleep longer than setTimeout can", () => {
	const time = clock(0);
	let rung = 0;
	const at = 40 * 24 * 3600_000;
	alarmAt(at, () => void rung++, time);
	time.fire();
	expect(rung).toBe(0);
	time.fire();
	expect([time.now(), rung]).toEqual([at, 1]);
});
