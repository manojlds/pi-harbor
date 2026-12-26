import { defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";

/** A tool that needs no key. */
export const wikipedia = defineTool({
	name: "wikipedia",
	description: "Searches Wikipedia and returns the beginnings of the three best articles",
	parameters: obj({ query: str() }),
	replay: "safe",
	execute: async ({ query }, _api, context) => {
		const url = new URL("https://en.wikipedia.org/w/api.php");
		url.search = new URLSearchParams({ action: "query", format: "json", formatversion: "2", generator: "search", gsrsearch: query, gsrlimit: "3", prop: "extracts|info", inprop: "url", exintro: "1", explaintext: "1", exlimit: "3" }).toString();
		const response = await fetch(url, { headers: { "user-agent": "pi-harbor-example" }, signal: AbortSignal.any([AbortSignal.timeout(15_000), ...(context.abortSignal ? [context.abortSignal] : [])]) });
		if (!response.ok) throw new Error(`Wikipedia answered ${response.status}`);
		const { query: found } = (await response.json()) as { query?: { pages: { index: number; title: string; fullurl: string; extract?: string }[] } };
		const pages = (found?.pages ?? []).sort((a, b) => a.index - b.index);
		return { output: [{ type: "text", text: pages.length === 0 ? "Nothing found." : pages.map((page) => `# ${page.title}\n${page.fullurl}\n${(page.extract ?? "").slice(0, 2_000)}`).join("\n\n") }] };
	},
});
