/** What went wrong: a sentence saying what did not happen, and the `api` error behind it, if any. */
export interface Failure {
	title: string;
	error?: string;
}

/** A delete the user has asked for and not confirmed yet. */
interface Confirmation {
	/** The question, naming what goes. */
	title: string;
	removes: string[];
	keeps: string[];
	/** The confirm button's label. */
	action: string;
	/** What the notice says once it is done. */
	done: string;
	run: () => Promise<Failure | null>;
}

/** Shown by the layout's one `ConfirmDialog`, so every delete asks the same way. */
export const confirmation: { current: Confirmation | null } = $state({ current: null });

/** What just happened, in words. It stays until dismissed, replaced, or the page is left. */
export const notice: { text: string } = $state({ text: '' });
